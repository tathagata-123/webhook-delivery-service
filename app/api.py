"""Read request bodies asynchronously; run database operations in worker threads."""
import hashlib
import hmac
import json
from contextlib import asynccontextmanager
from threading import BoundedSemaphore
from uuid import UUID

import anyio
import psycopg
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from psycopg_pool import PoolTimeout, TooManyRequests
from starlette.concurrency import run_in_threadpool

from app.db import make_pool
from app.intake import create_endpoint, publish, reject
from app.metrics import emit
from app.queue_store import delivery_status, event_status, scheduler_elected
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
            response = JSONResponse({'detail': 'server_saturated'}, 503,
                                    headers={'Retry-After': '1'})
            await response(scope, receive, send)
            return
        try:
            await self.app(scope, receive, send)
        finally:
            self.slots.release()


bearer = HTTPBearer(auto_error=False)


async def authenticate(request: Request, credentials: HTTPAuthorizationCredentials = Depends(bearer)):
    if credentials is not None and len(credentials.credentials) <= 256:
        digest = hashlib.sha256(credentials.credentials.encode()).hexdigest()
        for tenant in request.app.state.settings.tenants:
            if hmac.compare_digest(digest, tenant['credential_hash']):
                return UUID(tenant['id'])
    raise HTTPException(401, 'invalid_credentials', headers={'WWW-Authenticate': 'Bearer'})


def invalid_constant(value):
    raise ValueError('Non-JSON constant')


async def read_object(request, settings):
    media_type = request.headers.get('content-type', '').split(';')[0].strip().lower()
    if media_type != 'application/json':
        reject(415, 'content_type')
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

    # Leave headroom for another tenant even if one tenant's row is locked.
    # This is local backpressure. PostgreSQL still serializes all writers.
    reserve = 1 if len(settings.tenants) > 1 else 0
    tenant_ids = [UUID(t['id']) for t in settings.tenants]
    requests = {t: BoundedSemaphore(max(1, settings.concurrency - reserve)) for t in tenant_ids}
    writers = {t: anyio.Semaphore(max(1, settings.pool_size - reserve)) for t in tenant_ids}

    async def writer_tenant(tenant_id=Depends(authenticate)):
        if not requests[tenant_id].acquire(blocking=False):
            reject(503, 'tenant_saturated')
        try:
            yield tenant_id
        finally:
            requests[tenant_id].release()

    async def write(tenant_id, operation, *args):
        # Wait after the body is available and before consuming a thread or connection.
        slots = writers[tenant_id]
        with anyio.move_on_after(settings.pool_timeout) as timeout:
            await slots.acquire()
        if timeout.cancelled_caught:
            reject(503, 'tenant_saturated')
        try:
            return await run_in_threadpool(operation, app.state.pool, *args)
        finally:
            slots.release()

    async def db_unavailable(request, exc):
        return JSONResponse({'detail': 'database_unavailable'}, 503, headers={'Retry-After': '1'})

    for error in (PoolTimeout, TooManyRequests, psycopg.OperationalError):
        app.add_exception_handler(error, db_unavailable)

    @app.get('/healthz')
    def health():
        return {'status': 'ok'}

    @app.get('/readyz')
    def ready():
        try:
            with app.state.pool.connection() as conn, conn.transaction():
                row = conn.execute('''
                    SELECT g.outstanding, t.outstanding AS tenant_outstanding
                    FROM admission_guard g CROSS JOIN tenants t
                    WHERE g.singleton AND to_regclass('public.subscriptions') IS NOT NULL LIMIT 1
                ''').fetchone()
        except (psycopg.errors.UndefinedTable, psycopg.errors.UndefinedColumn):
            row = None
        if row is None:
            reject(503, 'schema_unavailable')
        return {'status': 'ready'}

    @app.get('/dispatcherz')
    def dispatcher():
        if not scheduler_elected(app.state.pool):
            reject(503, 'no_elected_dispatcher')
        return {'status': 'elected'}

    @app.post('/v1/endpoints', status_code=201)
    async def create(request: Request, tenant_id=Depends(writer_tenant)):
        _, body = await read_object(request, settings)
        return await write(tenant_id, create_endpoint, tenant_id, body)

    @app.post('/v1/events', status_code=202)
    async def ingest(request: Request, tenant_id=Depends(writer_tenant), idempotency_key: str = Header('')):
        if not 1 <= len(idempotency_key) <= 128 or any(ord(c) < 33 or ord(c) > 126 for c in idempotency_key):
            reject(422, 'invalid_idempotency_key')
        raw, body = await read_object(request, settings)
        return await write(tenant_id, publish, settings, tenant_id, idempotency_key, raw, body)

    @app.get('/v1/events/{event_id}')
    def get_event(event_id: UUID, request: Request, tenant_id=Depends(authenticate)):
        return event_status(request.app.state.pool, tenant_id, event_id)

    @app.get('/v1/deliveries/{delivery_id}')
    def get_delivery(delivery_id: UUID, request: Request, tenant_id=Depends(authenticate)):
        return delivery_status(request.app.state.pool, tenant_id, delivery_id)

    return app
