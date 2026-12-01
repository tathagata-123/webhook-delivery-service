"""Small async body-reading boundary; all database operations run in worker threads."""
import hashlib
import hmac
import json
from contextlib import asynccontextmanager
from threading import BoundedSemaphore
from uuid import UUID

import anyio
import psycopg
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from psycopg_pool import PoolTimeout, TooManyRequests
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.db import make_pool
from app.intake import EVENT_TYPE_PATTERN, publish, register_endpoint, reject, replay
from app.metrics import emit
from app.queue_store import delivery_status, event_status
from app.settings import load_settings


class AdmissionLimit:
    """Reject excess in-flight requests immediately; no unbounded application queue."""
    def __init__(self, app, limit):
        self.app = app
        self.slots = BoundedSemaphore(limit)

    async def __call__(self, scope, receive, send):
        if scope['type'] != 'http':
            await self.app(scope, receive, send)
            return
        if not self.slots.acquire(blocking=False):
            emit('rejection', reason='server_saturated', status=503)
            response = JSONResponse({'detail': {'reason': 'server_saturated'}}, 503,
                                    headers={'Retry-After': '1'})
            await response(scope, receive, send)
            return
        try:
            await self.app(scope, receive, send)
        finally:
            self.slots.release()


bearer = HTTPBearer(auto_error=False)


def authenticate(request: Request, credentials: HTTPAuthorizationCredentials = Depends(bearer)):
    if credentials is not None and len(credentials.credentials) <= 256:
        digest = hashlib.sha256(credentials.credentials.encode()).hexdigest()
        for tenant in request.app.state.settings.tenants:
            if hmac.compare_digest(digest, tenant['credential_hash']):
                request.state.tenant_id = UUID(tenant['id'])
                return request.state.tenant_id
    raise HTTPException(401, detail={'reason': 'invalid_credentials'},
                        headers={'WWW-Authenticate': 'Bearer'})


def operator(request: Request, tenant_id=Depends(authenticate),
             token: str = Header('', alias='X-Operator-Token')):
    if len(token) > 256 or not hmac.compare_digest(
            hashlib.sha256(token.encode()).hexdigest(), request.app.state.settings.operator_hash):
        reject(403, 'operator_required')
    return tenant_id


def invalid_constant(value):
    raise ValueError('Non-JSON constant')


async def read_object(request, settings):
    media_type = request.headers.get('content-type', '').split(';')[0].strip().lower()
    if media_type != 'application/json':
        reject(415, 'content_type')
    length = request.headers.get('content-length')
    if length is not None:
        try:
            declared = int(length)
        except ValueError:
            reject(400, 'invalid_content_length')
        if declared < 0:
            reject(400, 'invalid_content_length')
        if declared > settings.max_payload:
            reject(413, 'payload_too_large')
    raw = bytearray()
    try:
        with anyio.fail_after(settings.body_timeout):
            async for chunk in request.stream():
                if len(raw) + len(chunk) > settings.max_payload:
                    reject(413, 'payload_too_large')
                raw.extend(chunk)
    except TimeoutError:
        reject(408, 'body_timeout')
    try:
        value = json.loads(raw.decode('utf-8'), parse_constant=invalid_constant)
    except (UnicodeDecodeError, ValueError, RecursionError):
        reject(422, 'invalid_json_object')
    if not isinstance(value, dict):
        reject(422, 'invalid_json_object')
    return bytes(raw), value


def create_app(settings=None):
    if settings is None:
        settings = load_settings()

    @asynccontextmanager
    async def lifespan(app):
        pool = make_pool(settings)
        app.state.pool = pool
        try:
            await run_in_threadpool(pool.open, wait=True, timeout=5)
            yield
        finally:
            await run_in_threadpool(pool.close)

    app = FastAPI(title='Webhook receipt and durable queue', version='1.0', lifespan=lifespan)
    app.state.settings = settings
    app.add_middleware(AdmissionLimit, limit=settings.concurrency)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request, exc):
        emit('rejection', reason='validation', status=422, tenant_id=getattr(request.state, 'tenant_id', None))
        return await request_validation_exception_handler(request, exc)

    @app.exception_handler(StarletteHTTPException)
    async def http_error(request, exc):
        reason = exc.detail.get('reason', 'http_error') if isinstance(exc.detail, dict) else 'http_error'
        emit('rejection', reason=reason, status=exc.status_code, tenant_id=getattr(request.state, 'tenant_id', None))
        return JSONResponse({'detail': exc.detail}, exc.status_code, headers=exc.headers)

    async def db_unavailable(request, exc):
        reason = 'database_unavailable'
        if isinstance(exc, (PoolTimeout, TooManyRequests)):
            reason = 'pool_busy'
        elif isinstance(exc, psycopg.errors.LockNotAvailable):
            reason = 'guard_busy'
        elif isinstance(exc, psycopg.errors.QueryCanceled):
            reason = 'database_timeout'
        emit('rejection', reason=reason, status=503, tenant_id=getattr(request.state, 'tenant_id', None))
        return JSONResponse({'detail': {'reason': reason}}, 503, headers={'Retry-After': '1'})

    for error in (PoolTimeout, TooManyRequests, psycopg.OperationalError):
        app.add_exception_handler(error, db_unavailable)

    @app.get('/healthz')
    def health():
        return {'status': 'ok'}

    @app.get('/readyz')
    def ready(request: Request):
        try:
            with request.app.state.pool.connection() as conn:
                with conn.transaction():
                    row = conn.execute('''SELECT singleton FROM admission_guard
                                          WHERE to_regclass('public.subscriptions') IS NOT NULL''').fetchone()
                    if row is None:
                        reject(503, 'schema_unavailable', 1)
        except psycopg.errors.UndefinedTable:
            reject(503, 'schema_unavailable', 1)
        return {'status': 'ready'}

    event_type_schema = {'type': 'string', 'minLength': 1, 'maxLength': 64,
                         'pattern': '^' + EVENT_TYPE_PATTERN + '$'}

    @app.post('/v1/endpoints', status_code=201,
              responses={200: {'description': 'Same binding and subscription set, regardless of order'},
                         409: {'description': 'immutable_binding_mismatch or immutable_subscriptions_mismatch'}},
              openapi_extra={'requestBody': {'required': True, 'content': {'application/json': {
                  'schema': {'type': 'object', 'required': ['alias'], 'additionalProperties': False,
                             'properties': {'alias': {'type': 'string', 'example': 'primary'},
                                            'event_types': {
                                                'description': 'Immutable, case-sensitive subscriptions; omitted means ["*"].',
                                                'default': ['*'], 'oneOf': [
                                                    {'type': 'array', 'minItems': 1, 'maxItems': 16,
                                                     'uniqueItems': True, 'items': event_type_schema},
                                                    {'type': 'array', 'minItems': 1, 'maxItems': 1,
                                                     'items': {'type': 'string', 'enum': ['*']}}]}}}}}}})
    async def register(request: Request, tenant_id=Depends(authenticate)):
        _, body = await read_object(request, settings)
        if (set(body) - {'alias', 'event_types'} or not isinstance(body.get('alias'), str)
                or not 1 <= len(body['alias']) <= 64):
            reject(422, 'invalid_endpoint_request')
        result, status = await run_in_threadpool(register_endpoint, request.app.state.pool,
                                               settings, tenant_id, body['alias'], body.get('event_types', ['*']))
        return JSONResponse(jsonable_encoder(result), status)

    @app.post('/v1/events', status_code=202,
              description='New events route by exact, case-sensitive type or wildcard. Without type, only '
                          'wildcard endpoints match. Identical accepted bytes return the original receipt '
                          'before type validation or routing. No destinations: 422 no_endpoints or '
                          'no_matching_endpoints; neither consumes a token.',
              openapi_extra={'requestBody': {'required': True, 'content': {'application/json': {
                  'schema': {'type': 'object', 'properties': {'type': event_type_schema},
                             'example': {'type': 'order.created', 'order_id': 101}}}}}})
    async def ingest(request: Request, tenant_id=Depends(authenticate),
                     key: str = Header('', alias='Idempotency-Key')):
        if not 1 <= len(key) <= 128 or any(ord(c) < 33 or ord(c) > 126 for c in key):
            reject(422, 'invalid_idempotency_key')
        raw, _ = await read_object(request, settings)
        result = await run_in_threadpool(publish, request.app.state.pool, settings, tenant_id, key, raw)
        return JSONResponse(jsonable_encoder(result), 202)

    @app.get('/v1/events/{event_id}')
    def get_event(event_id: UUID, request: Request, tenant_id=Depends(authenticate)):
        return event_status(request.app.state.pool, tenant_id, event_id)

    @app.post('/v1/deliveries/{delivery_id}/replay', status_code=202)
    async def replay_delivery(delivery_id: UUID, request: Request, tenant_id=Depends(operator)):
        _, body = await read_object(request, settings)
        if (set(body) != {'expected_run', 'reason'} or type(body['expected_run']) is not int
                or not 1 <= body['expected_run'] < 2147483647
                or not isinstance(body['reason'], str) or not 1 <= len(body['reason']) <= 256
                or not body['reason'].strip() or '\x00' in body['reason']):
            reject(422, 'invalid_replay')
        result = await run_in_threadpool(replay, request.app.state.pool, settings, tenant_id,
                                        delivery_id, body['expected_run'], body['reason'])
        return JSONResponse(jsonable_encoder(result), 202)

    @app.get('/v1/deliveries/{delivery_id}')
    def get_delivery(delivery_id: UUID, request: Request, tenant_id=Depends(authenticate),
                     after_generation: int = Query(0, ge=0, le=9223372036854775807),
                     after_run: int = Query(0, ge=0, le=2147483647),
                     limit: int = Query(20, ge=1, le=100)):
        return delivery_status(request.app.state.pool, tenant_id, delivery_id,
                               after_generation, after_run, limit)

    return app
