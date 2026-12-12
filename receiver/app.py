"""Independent verifier and transactional inbox; local faults never precede verification."""
import hashlib
import hmac
import os
import re
import time
from contextlib import asynccontextmanager
from types import SimpleNamespace
from uuid import UUID

import psycopg
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout, TooManyRequests
from starlette.concurrency import run_in_threadpool

from app.api import AdmissionLimit, read_object
from app.metrics import emit
from app.settings import load_signing_keys


BODY = SimpleNamespace(max_payload=65536, body_timeout=5)


def verify(headers, raw, path, secret, now):
    required = ('content-type', 'webhook-version', 'webhook-timestamp', 'webhook-endpoint-id',
                'webhook-delivery-id', 'webhook-signature')
    if any(len(headers.getlist(name)) != 1 for name in required):
        raise HTTPException(401)
    timestamp = headers['webhook-timestamp']
    try:
        endpoint = UUID(headers['webhook-endpoint-id'])
        delivery = UUID(headers['webhook-delivery-id'])
        if (headers['webhook-version'] != 'v1' or str(endpoint) != headers['webhook-endpoint-id']
                or str(delivery) != headers['webhook-delivery-id'] or len(timestamp) > 12
                or str(int(timestamp)) != timestamp or abs(now - int(timestamp)) > 300):
            raise HTTPException(401)
        prefix = f'v1.{timestamp}.{path}.{endpoint}.{delivery}.'.encode('ascii')
        expected = hmac.new(secret.encode(), prefix + raw, hashlib.sha256).hexdigest()
        if hmac.compare_digest(expected, headers['webhook-signature']):
            return endpoint, delivery
    except (ValueError, TypeError):
        pass
    raise HTTPException(401)


def receive(pool, endpoint, delivery, faults_enabled):
    fault = None
    with pool.connection() as conn:
        with conn.transaction():
            conn.execute('''
                INSERT INTO arrivals (endpoint_id, delivery_id) VALUES (%s, %s)
                ON CONFLICT (endpoint_id, delivery_id) DO UPDATE
                SET requests = arrivals.requests + 1, last_at = clock_timestamp()
            ''', (endpoint, delivery))
            if faults_enabled:
                fault = conn.execute('SELECT * FROM faults WHERE endpoint_id = %s FOR UPDATE',
                                     (endpoint,)).fetchone()
                if fault and fault['statuses']:
                    conn.execute('UPDATE faults SET statuses = statuses[2:] WHERE endpoint_id = %s', (endpoint,))
                elif fault:
                    conn.execute('''
                        UPDATE faults SET commit_delay = 0, rollback_once = false, gate_once = false
                        WHERE endpoint_id = %s
                    ''', (endpoint,))
    emit('receiver_arrival', endpoint_id=endpoint, delivery_id=delivery)
    if fault and fault['statuses']:
        # Error headers can be slow too; the arrival transaction is already closed.
        time.sleep(fault['slow_headers'])
        return fault['statuses'][0]  # Scripted pre-accept errors never enter the business transaction.
    try:
        with pool.connection() as conn:
            with conn.transaction():
                inserted = conn.execute('''
                    INSERT INTO inbox (endpoint_id, delivery_id) VALUES (%s, %s)
                    ON CONFLICT DO NOTHING RETURNING delivery_id
                ''', (endpoint, delivery)).fetchone()
                if inserted:
                    if fault and fault['rollback_once']:
                        raise RuntimeError('test rollback')
                    conn.execute('''
                        INSERT INTO business (endpoint_id, effects) VALUES (%s, 1)
                        ON CONFLICT (endpoint_id) DO UPDATE SET effects = business.effects + 1
                    ''', (endpoint,))
    except RuntimeError:
        emit('receiver_rollback', endpoint_id=endpoint, delivery_id=delivery)
        return 503
    # Inbox and business have committed. No connection/transaction is held during waits.
    emit('receiver_commit', endpoint_id=endpoint, delivery_id=delivery, inserted=bool(inserted))
    if fault:
        if fault['gate_once']:
            with pool.connection() as conn:
                conn.execute('UPDATE faults SET gate_entered = true WHERE endpoint_id = %s', (endpoint,))
            end = time.monotonic() + 30
            while time.monotonic() < end:
                with pool.connection() as conn:
                    released = conn.execute('SELECT released FROM faults WHERE endpoint_id = %s', (endpoint,)).fetchone()
                if released and released['released']:
                    break
                time.sleep(0.05)
        time.sleep(max(fault['slow_headers'], fault['commit_delay']))
    return 204


def create_app(signing_keys=None, database_url=None, faults_enabled=None):
    if signing_keys is None:
        signing_keys = load_signing_keys()
    if database_url is None:
        database_url = os.environ['RECEIVER_DATABASE_URL']
    if faults_enabled is None:
        faults_enabled = os.environ.get('RECEIVER_FAULTS') == '1'
    if faults_enabled and os.environ.get('LOCAL_DEMO') != '1':
        raise ValueError('Faults require LOCAL_DEMO=1')

    @asynccontextmanager
    async def lifespan(app):
        pool = ConnectionPool(database_url, min_size=1, max_size=4, max_waiting=32, timeout=1,
                              kwargs={'autocommit': True, 'row_factory': dict_row, 'connect_timeout': 3,
                                      'options': '-c statement_timeout=3000 -c lock_timeout=2000'}, open=False)
        app.state.pool = pool
        await run_in_threadpool(pool.open, wait=True, timeout=5)
        try:
            yield
        finally:
            await run_in_threadpool(pool.close)

    app = FastAPI(lifespan=lifespan, redirect_slashes=False, docs_url=None, redoc_url=None, openapi_url=None)
    app.add_middleware(AdmissionLimit, limit=32)

    async def unavailable(request, exc):
        return Response(status_code=503)
    for error in (psycopg.OperationalError, PoolTimeout, TooManyRequests):
        app.add_exception_handler(error, unavailable)

    @app.get('/healthz')
    def health():
        with app.state.pool.connection() as conn:
            conn.execute('SELECT 1 FROM inbox LIMIT 1')
        return {'status': 'ready'}

    @app.post('/hooks/{tenant_id}/{slug}')
    async def webhook(tenant_id: UUID, slug: str, request: Request):
        secret = signing_keys.get(str(tenant_id))
        path = f'/hooks/{tenant_id}/{slug}'
        if (not secret or not re.fullmatch(r'[a-z][a-z0-9_]{0,31}', slug)
                or request.scope.get('raw_path') != path.encode() or request.scope['query_string']):
            raise HTTPException(404)
        raw, _ = await read_object(request, BODY)
        endpoint, delivery = verify(request.headers, raw, path, secret, time.time())
        status = await run_in_threadpool(receive, app.state.pool, endpoint, delivery, faults_enabled)
        return Response(status_code=status, headers={'Retry-After': '1'} if status in (429, 503) else None)

    return app
