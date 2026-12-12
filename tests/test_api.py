import json
from dataclasses import replace

import anyio
import pytest
from starlette.responses import JSONResponse

from app.api import AdmissionLimit, create_app
from app.settings import load_settings
from tests.test_intake import RAW, counts, headers, create, send


@pytest.mark.parametrize('raw', [b'[]', b'null', b'"text"', b'{', b'{"x":NaN}', b'{"x":Infinity}', b'{"x":"\xff"}'])
def test_invalid_json(service, raw):
    create(service)
    assert send(service, raw=raw).status_code == 422
    assert counts(service)['events'] == 0


@pytest.mark.parametrize('key', ['', 'a' * 129, 'has space'])
def test_invalid_key(service, key):
    assert send(service, key=key).status_code == 422


def test_content_type_and_exact_limit(service):
    create(service)
    h = headers(service)
    h['Content-Type'] = 'text/plain'
    assert service.client.post('/v1/events', headers=h, content=RAW).status_code == 415
    raw = RAW.ljust(65536)
    assert len(raw) == 65536
    assert send(service, raw=raw).status_code == 202
    assert send(service, key='large', raw=raw + b' ').status_code == 413
    assert counts(service)['events'] == 1


@pytest.mark.parametrize('length', [None, '1'])
def test_streamed_actual_bytes_are_bounded(service, length):
    create(service)
    h = headers(service)
    if length is not None:
        h['Content-Length'] = length
    def chunks():
        yield b'{"x":"'
        for _ in range(17):
            yield b'x' * 4096
        yield b'"}'
    response = service.client.post('/v1/events', headers=h, content=chunks())
    assert response.status_code == 413
    assert counts(service)['events'] == 0


def test_valid_chunked_body_preserves_bytes(service):
    create(service)
    response = service.client.post('/v1/events', headers=headers(service), content=iter([RAW[:5], RAW[5:]]))
    assert response.status_code == 202
    assert send(service).json() == response.json()


def test_health_and_api_surface(service):
    assert service.client.get('/healthz').status_code == 200
    assert service.client.get('/readyz').status_code == 200
    assert service.client.get('/docs').status_code == 200
    schema = service.client.get('/openapi.json').json()
    assert 'HTTPBearer' in schema['components']['securitySchemes']
    assert set(schema['paths']) == {
        '/healthz', '/readyz', '/v1/endpoints', '/v1/events',
        '/v1/events/{event_id}', '/v1/deliveries/{delivery_id}'}
    delivery = schema['paths']['/v1/deliveries/{delivery_id}']
    assert set(delivery) == {'get'}
    assert [p['name'] for p in delivery['get']['parameters']] == ['delivery_id']


@pytest.mark.anyio
async def test_finite_server_concurrency():
    entered = anyio.Event()
    release = anyio.Event()
    responses = []
    async def slow_app(scope, receive, send):
        entered.set()
        await release.wait()
        await JSONResponse({'ok': True})(scope, receive, send)
    async def receive():
        return {'type': 'http.request', 'body': b''}
    async def capture(message):
        responses.append(message)
    limit = AdmissionLimit(slow_app, 1)
    scope = {'type': 'http'}
    async with anyio.create_task_group() as group:
        group.start_soon(limit, scope, receive, capture)
        await entered.wait()
        await limit(scope, receive, capture)
        assert responses[0]['status'] == 503
        assert (b'retry-after', b'1') in responses[0]['headers']
        assert json.loads(responses[1]['body'])['detail'] == 'server_saturated'
        release.set()
    assert responses[2]['status'] == 200
    assert limit.slots.acquire(blocking=False)
    limit.slots.release()


@pytest.mark.anyio
async def test_slow_body_timeout(service):
    import httpx
    app = create_app(replace(service.settings, body_timeout=0.02))
    async def slow_body():
        yield b'{'
        await anyio.sleep(0.1)
        yield b'}'
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
        response = await client.post('/v1/events', headers=headers(service), content=slow_body())
    assert response.status_code == 408
    assert counts(service)['events'] == 0


def test_demo_credentials_require_local_mode(monkeypatch):
    monkeypatch.delenv('LOCAL_DEMO')
    with pytest.raises(ValueError, match='Demo credentials'):
        load_settings()


@pytest.mark.parametrize('table', ['admission_guard', 'subscriptions'])
def test_readiness_without_schema(service, table):
    service.conn.execute(f'ALTER TABLE {table} RENAME TO saved_table')
    try:
        response = service.client.get('/readyz')
        assert response.status_code == 503
        assert response.json()['detail'] == 'schema_unavailable'
    finally:
        service.conn.execute(f'ALTER TABLE saved_table RENAME TO {table}')
