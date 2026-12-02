"""Independent verifier and transactional inbox; local faults never precede verification."""
import hashlib
import hmac
import json
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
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


BODY = SimpleNamespace(max_payload=65536, body_timeout=5)


def verify(headers, raw, endpoint, secret, now):
    try:
        timestamp = headers['webhook-timestamp']
        delivery = headers['webhook-delivery-id']
        if (headers['webhook-version'] != 'v1' or headers['webhook-endpoint-id'] != endpoint
                or str(UUID(delivery)) != delivery or len(timestamp) > 12
                or str(int(timestamp)) != timestamp or abs(now - int(timestamp)) > 300):
            return None
        prefix = f'v1.{timestamp}.{endpoint}.{delivery}.'.encode('ascii')
        expected = hmac.new(secret.encode('utf-8'), prefix + raw, hashlib.sha256).hexdigest()
        if hmac.compare_digest(expected, headers['webhook-signature']):
            return UUID(delivery)
    except (KeyError, ValueError, TypeError, UnicodeError):
        pass
    return None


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


def create_app(config=None, database_url=None, faults_enabled=None):
    if config is None:
        config = json.loads(Path(os.environ['RECEIVER_CONFIG']).read_text())
    if database_url is None:
        database_url = os.environ['RECEIVER_DATABASE_URL']
    if faults_enabled is None:
        faults_enabled = os.environ.get('RECEIVER_FAULTS') == '1'
    if faults_enabled and (os.environ.get('LOCAL_DEMO') != '1' or not config.get('control_token')):
        raise ValueError('Faults require LOCAL_DEMO=1 and a separate control token')
    routes = config['routes']
    if not 1 <= len(routes) <= 1024 or len({r['endpoint_id'] for r in routes.values()}) != len(routes):
        raise ValueError('Invalid bounded receiver roster')
    for path, binding in routes.items():
        if not path.startswith('/') or path.startswith('/_') or str(UUID(binding['endpoint_id'])) != binding['endpoint_id']:
            raise ValueError('Invalid receiver route')
    endpoints = {r['endpoint_id'] for r in routes.values()}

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

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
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

    @app.post('/_local/faults/{endpoint_id}')
    async def control(endpoint_id: UUID, request: Request):
        if not faults_enabled:
            raise HTTPException(404)
        token = request.headers.get('x-control-token', '')
        if len(token) > 256 or not hmac.compare_digest(token.encode(), config['control_token'].encode()):
            raise HTTPException(403)
        if str(endpoint_id) not in endpoints:
            raise HTTPException(404)
        _, body = await read_object(request, BODY)
        if body == {'release': True}:
            def release():
                with app.state.pool.connection() as conn:
                    conn.execute('UPDATE faults SET released = true WHERE endpoint_id = %s', (endpoint_id,))
            await run_in_threadpool(release)
            return {'released': True}
        allowed = {'statuses', 'slow_headers', 'commit_delay', 'rollback_once', 'gate_once'}
        statuses = body.get('statuses', [])
        if (set(body) - allowed or not isinstance(statuses, list) or len(statuses) > 32
                or any(type(s) is not int or s not in (400, 401, 403, 404, 410, 422, 429, 503) for s in statuses)
                or any(type(body.get(k, 0)) not in (int, float) or not 0 <= body.get(k, 0) <= 30
                       for k in ('slow_headers', 'commit_delay'))
                or any(type(body.get(k, False)) is not bool for k in ('rollback_once', 'gate_once'))):
            raise HTTPException(422)
        def configure():
            with app.state.pool.connection() as conn:
                conn.execute('''
                    INSERT INTO faults (endpoint_id, statuses, slow_headers, commit_delay, rollback_once, gate_once)
                    VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (endpoint_id) DO UPDATE
                    SET statuses = EXCLUDED.statuses, slow_headers = EXCLUDED.slow_headers,
                        commit_delay = EXCLUDED.commit_delay, rollback_once = EXCLUDED.rollback_once,
                        gate_once = EXCLUDED.gate_once, gate_entered = false, released = false
                ''', (endpoint_id, statuses, body.get('slow_headers', 0), body.get('commit_delay', 0),
                      body.get('rollback_once', False), body.get('gate_once', False)))
        await run_in_threadpool(configure)
        return {'configured': True}

    @app.post('/{path:path}')
    async def webhook(path: str, request: Request):
        binding = routes.get('/' + path)
        if binding is None:
            raise HTTPException(404)
        raw, _ = await read_object(request, BODY)
        names = ('webhook-version', 'webhook-timestamp', 'webhook-endpoint-id', 'webhook-delivery-id', 'webhook-signature')
        if any(len(request.headers.getlist(name)) != 1 for name in names):
            raise HTTPException(401)
        delivery = verify(request.headers, raw, binding['endpoint_id'], binding['secret'], time.time())
        if delivery is None:
            emit('receiver_rejection', reason='signature')
            raise HTTPException(401)
        status = await run_in_threadpool(receive, app.state.pool, UUID(binding['endpoint_id']), delivery, faults_enabled)
        return Response(status_code=status, headers={'Retry-After': '1'} if status in (429, 503) else None)

    return app
