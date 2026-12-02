import json
import os
from dataclasses import replace
from pathlib import Path

import anyio
import pytest
from fastapi.testclient import TestClient
from starlette.responses import JSONResponse

from app.api import AdmissionLimit, create_app
from app.settings import load_settings
from tests.test_intake import RAW, counts, headers, register, send


@pytest.mark.parametrize('raw', [b'[]', b'null', b'"text"', b'{', b'{"x":NaN}', b'{"x":Infinity}', b'{"x":"\xff"}'])
def test_invalid_json(service, raw):
    register(service)
    assert send(service, raw=raw).status_code == 422
    assert counts(service)['events'] == 0


@pytest.mark.parametrize('key', ['', 'a' * 129, 'has space'])
def test_invalid_key(service, key):
    assert send(service, key=key).status_code == 422


def test_content_type_and_exact_limit(service):
    register(service)
    h = headers(service)
    h['Content-Type'] = 'text/plain'
    assert service.client.post('/v1/events', headers=h, content=RAW).status_code == 415
    raw = b'{"x":"' + b'a' * (65536 - 8) + b'"}'
    assert len(raw) == 65536
    assert send(service, raw=raw).status_code == 202
    assert send(service, key='large', raw=raw + b' ').status_code == 413
    assert counts(service)['events'] == 1


@pytest.mark.parametrize('length', [None, '1'])
def test_streamed_actual_bytes_are_bounded(service, length):
    register(service)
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
    register(service)
    response = service.client.post('/v1/events', headers=headers(service), content=iter([RAW[:5], RAW[5:]]))
    assert response.status_code == 202
    assert send(service).json() == response.json()


def test_health_docs_and_pagination_bounds(service):
    assert service.client.get('/healthz').status_code == 200
    assert service.client.get('/readyz').status_code == 200
    assert service.client.get('/docs').status_code == 200
    schema = service.client.get('/openapi.json').json()
    assert 'HTTPBearer' in schema['components']['securitySchemes']
    for path in ('events', 'endpoints'):
        assert 'requestBody' in schema['paths']['/v1/' + path]['post']
    register(service)
    delivery = send(service).json()['deliveries'][0]['delivery_id']
    for query in ('limit=0', 'limit=101', 'after_generation=-1', 'after_run=-1'):
        assert service.client.get(f'/v1/deliveries/{delivery}?{query}', headers=headers(service)).status_code == 422


def test_attempt_and_replay_cursor_pages(service):
    register(service)
    delivery = send(service).json()['deliveries'][0]['delivery_id']
    # Seed history directly so pagination is independent of delivery timing.
    for n in range(1, 4):
        service.conn.execute('''
            INSERT INTO attempts (delivery_id, generation, run, claim_number, claimed_at, lease_until)
            VALUES (%s, %s, %s, 1, clock_timestamp(), clock_timestamp() + interval '1 minute')
        ''', (delivery, n, n))
        service.conn.execute('''
            INSERT INTO replays (delivery_id, from_run, to_run, operator, reason, replayed_at)
            VALUES (%s, %s, %s, 'operator-id', 'test audit fixture', clock_timestamp())
        ''', (delivery, n, n + 1))
    first = service.client.get(f'/v1/deliveries/{delivery}?limit=2', headers=headers(service)).json()
    assert [a['generation'] for a in first['attempts']] == [1, 2]
    assert [r['from_run'] for r in first['replays']] == [1, 2]
    assert first['next_generation'] == first['next_from_run'] == 2
    second = service.client.get(f'/v1/deliveries/{delivery}?limit=2&after_generation=2&after_run=2', headers=headers(service)).json()
    assert [a['generation'] for a in second['attempts']] == [3]
    assert [r['from_run'] for r in second['replays']] == [3]
    assert second['next_generation'] is second['next_from_run'] is None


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
        assert json.loads(responses[1]['body'])['detail']['reason'] == 'server_saturated'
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


def test_configuration_secure_defaults(service, monkeypatch, tmp_path):
    monkeypatch.delenv('LOCAL_DEMO')
    with pytest.raises(ValueError, match='Demo credentials'):
        load_settings()
    monkeypatch.setenv('LOCAL_DEMO', '1')
    config_path = tmp_path / 'config.json'
    config = json.loads(Path(os.environ['CONFIG_PATH']).read_text())
    config['bindings'][0]['url'] = 'http://untrusted.example/hook'
    config_path.write_text(json.dumps(config))
    monkeypatch.setenv('CONFIG_PATH', str(config_path))
    with pytest.raises(ValueError, match='HTTPS'):
        load_settings()
    config['bindings'][0]['url'] = 'https://trusted.example/hook'
    config['local_demo'] = False
    for binding in config['bindings']:
        binding['url'] = 'https://trusted.example/' + binding['alias']
    config_path.write_text(json.dumps(config))
    monkeypatch.delenv('LOCAL_DEMO')
    assert load_settings().bindings[0].url.startswith('https://')


def test_registration_binding_cannot_drift(service):
    register(service)
    bindings = list(service.settings.bindings)
    bindings[0] = replace(bindings[0], url='https://new.example/hook')
    with TestClient(create_app(replace(service.settings, bindings=tuple(bindings)))) as client:
        result = client.post('/v1/endpoints', headers=headers(service), json={'alias': 'primary'})
        assert result.status_code == 409
    assert service.conn.execute('SELECT count(*) AS n FROM endpoints').fetchone()['n'] == 1


def test_readiness_without_schema(service):
    service.conn.execute('ALTER TABLE admission_guard RENAME TO saved_guard')
    try:
        response = service.client.get('/readyz')
        assert response.status_code == 503
        assert response.json()['detail']['reason'] == 'schema_unavailable'
    finally:
        service.conn.execute('ALTER TABLE saved_guard RENAME TO admission_guard')
