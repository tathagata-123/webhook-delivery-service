from dataclasses import replace
from uuid import uuid4

import anyio
import httpx
import pytest

from app.api import create_app
from app.settings import load_settings
from tests.helpers import RAW, counts, create, headers, send


def test_tenant_boundary_and_status(service):
    for route in ('events', 'endpoints'):
        for auth in ({}, {'Authorization': 'Bearer unknown'}):
            assert service.client.post('/v1/' + route, headers=auth).status_code == 401
    create(service)
    create(service, tenant='beta')
    receipt = send(service).json()
    other = send(service, raw=b'{"type":"order_created","tenant_id":"alpha"}', tenant='beta').json()
    assert other['event_id'] != receipt['event_id']
    target, = receipt['deliveries']
    for route, identity in [('events', receipt['event_id']), ('deliveries', target['delivery_id'])]:
        url = f'/v1/{route}/{identity}'
        assert service.client.get(url).status_code == 401
        foreign = service.client.get(url, headers=headers(service, 'beta'))
        unknown = service.client.get(f'/v1/{route}/{uuid4()}', headers=headers(service, 'beta'))
        assert foreign.status_code == unknown.status_code == 404 and foreign.json() == unknown.json()
        status = service.client.get(url, headers=headers(service)).json()
        assert status['event_id'] == receipt['event_id'] and status['accepted_at'] == receipt['accepted_at']
        if route == 'events':
            status, = status['deliveries']
            assert status['delivery_id'] == target['delivery_id']
        else:
            assert status['id'] == identity
        assert status['endpoint_id'] == target['endpoint_id']
        assert (status['state'], status['claim_count'], status['status']) == ('ready', 0, None)


def test_only_canonical_tenant_receiver(service):
    prefix = f'http://receiver:9000/hooks/{service.alpha}/'
    url = prefix + 'orders'
    for invalid in (url.replace('receiver', 'localhost'), url.replace('receiver', 'user@receiver'),
                    url.replace(service.alpha, service.beta), url.replace('9000', '9001'),
                    prefix + '%6frders', url + '?x', prefix + 'a' * 33):
        response = service.client.post('/v1/endpoints', headers=headers(service),
                                       json={'url': invalid, 'event_types': ['*']})
        assert response.status_code == 422
    extra = {'url': url, 'event_types': ['*'], 'tenant_id': service.beta}
    assert service.client.post('/v1/endpoints', headers=headers(service), json=extra).status_code == 422
    slug = 'a' + '0_' * 15 + 'z'
    result = create(service, slug)
    assert result.status_code == 201
    stored = service.conn.execute('SELECT id::text AS endpoint_id, receiver_url FROM endpoints').fetchall()
    assert stored == [{**result.json(), 'receiver_url': prefix + slug}]


@pytest.mark.anyio
async def test_actual_stream_limit_and_exact_bytes(service):
    create(service)
    assert send(service, raw=b'{"type":"order_created","n":NaN}').status_code == 422
    assert send(service, key='x' * 129).status_code == 422
    h = headers(service)
    assert service.client.post('/v1/events', headers={**h, 'Content-Type': 'text/plain'}, content=RAW).status_code == 415
    raw = RAW.ljust(65536)

    async def chunks():
        yield raw
        yield b' '
        pytest.fail('Read past the byte limit')

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=service.app), base_url='http://test') as client:
        oversized = await client.post('/v1/events', headers={**h, 'Content-Length': '1'}, content=chunks())
        assert oversized.status_code == 413
    response = service.client.post('/v1/events', headers=h, content=iter([raw[:5], raw[5:]]))
    assert response.status_code == 202
    assert send(service, raw=raw).json() == response.json() and counts(service)['events'] == 1


@pytest.mark.anyio
async def test_inflight_bound_timeout_and_release(service):
    app = create_app(replace(service.settings, concurrency=1, body_timeout=0.2))
    entered = anyio.Event()

    async def blocked():
        yield b'{'
        entered.set()
        await anyio.sleep(2)

    async def stream():
        r = await client.post('/v1/events', headers=headers(service), content=blocked())
        assert r.status_code == 408

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
        async with anyio.create_task_group() as group:
            group.start_soon(stream)
            await entered.wait()
            r = await client.get('/healthz')
            assert r.status_code == 503 and r.headers['retry-after'] == '1'
            assert r.json()['detail'] == 'server_saturated'
        assert (await client.get('/healthz')).status_code == 200
    assert counts(service)['events'] == 0


def test_demo_credentials_require_local_mode(monkeypatch):
    monkeypatch.delenv('LOCAL_DEMO')
    with pytest.raises(ValueError, match='Demo credentials'):
        load_settings()


def test_missing_guard_fails_closed(service, conn):
    create(service)
    assert service.client.get('/readyz').status_code == 200
    conn.execute('DELETE FROM admission_guard')
    for response in (create(service, 'backup'), send(service), service.client.get('/readyz')):
        assert response.status_code == 503
    assert conn.execute('SELECT count(*) AS n FROM endpoints').fetchone()['n'] == 1
    assert counts(service)['events'] == 0


@pytest.mark.parametrize('table', ['admission_guard', 'subscriptions'])
def test_readiness_without_schema(service, conn, table):
    conn.execute(f'ALTER TABLE {table} RENAME TO saved_table')
    try:
        response = service.client.get('/readyz')
        assert response.status_code == 503 and response.json()['detail'] == 'schema_unavailable'
    finally:
        conn.execute(f'ALTER TABLE saved_table RENAME TO {table}')
