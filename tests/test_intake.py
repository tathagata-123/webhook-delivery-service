import hashlib
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from decimal import Decimal
from threading import Barrier
from time import monotonic, sleep
from uuid import UUID, uuid4

import psycopg
import pytest
from fastapi.testclient import TestClient

from app.api import create_app
from app.intake import publish
from app.settings import Binding


RAW = b'{ "kind": "created", "n": 1 }\n'


def headers(service, tenant='alpha', key='one'):
    return {'Authorization': 'Bearer ' + service.secrets[tenant + '_token'],
            'Content-Type': 'application/json', 'Idempotency-Key': key}


def register(service, alias='primary', tenant='alpha'):
    return service.client.post('/v1/endpoints', headers=headers(service, tenant), json={'alias': alias})


def send(service, key='one', raw=RAW, tenant='alpha'):
    return service.client.post('/v1/events', headers=headers(service, tenant, key), content=raw)


def counts(service):
    return service.conn.execute('''
        SELECT (SELECT count(*) FROM events) AS events,
               (SELECT count(*) FROM deliveries) AS deliveries,
               (SELECT count(*) FROM attempts) AS attempts
    ''').fetchone()


def bucket(service):
    return service.conn.execute('SELECT token_balance, last_refill FROM tenants WHERE id = %s',
                                (service.alpha,)).fetchone()


def test_receipt_exact_bytes_and_duplicate_at_capacity_after_registration(service):
    assert register(service).status_code == 201
    assert register(service).status_code == 200
    assert register(service, 'backup').status_code == 201
    service.conn.execute("UPDATE tenants SET backlog_cap = 2, last_refill = clock_timestamp() + interval '1 hour'")
    first = send(service)
    assert first.status_code == 202
    assert set(first.json()) == {'event_id', 'accepted_at', 'deliveries'}
    assert [d['alias'] for d in first.json()['deliveries']] == ['backup', 'primary']
    charged = bucket(service)
    assert charged['token_balance'] == 9
    assert register(service, 'audit').status_code == 201
    assert send(service).json() == first.json()
    assert bucket(service) == charged
    conflict = send(service, raw=b'{"n":1,"kind":"created"}')
    assert conflict.status_code == 409
    full = send(service, key='two')
    assert full.status_code == 429 and full.json()['detail']['reason'] == 'tenant_backlog'
    assert full.headers['retry-after'] == '1'
    assert bucket(service) == charged
    assert counts(service) == {'events': 1, 'deliveries': 2, 'attempts': 0}
    event = service.conn.execute('SELECT * FROM events').fetchone()
    assert event['raw_payload'] == RAW and event['payload_hash'] == hashlib.sha256(RAW).digest()
    assert event['accepted_at'].tzinfo is not None
    status = service.client.get('/v1/events/' + first.json()['event_id'], headers=headers(service))
    destinations = status.json()['deliveries']
    assert [d['alias'] for d in destinations] == ['backup', 'primary']
    assert all(d['state'] == 'ready' and d['claim_count'] == 0 for d in destinations)
    delivery_id = first.json()['deliveries'][0]['delivery_id']
    detail = service.client.get('/v1/deliveries/' + delivery_id, headers=headers(service)).json()
    assert set(detail) == {'id', 'event_id', 'endpoint_id', 'state', 'claim_count', 'created_at',
                           'available_at', 'deadline', 'lease_until', 'terminal_at', 'last_status', 'last_outcome'}
    assert (detail['state'], detail['claim_count']) == ('ready', 0)
    assert detail['id'] == delivery_id and detail['event_id'] == first.json()['event_id']
    assert detail['endpoint_id'] == destinations[0]['endpoint_id']


@pytest.mark.parametrize('different', [False, True])
def test_parallel_duplicate_bodies(service, different):
    register(service)
    service.conn.execute("UPDATE tenants SET last_refill = clock_timestamp() + interval '1 hour'")
    barrier = Barrier(4)
    def submit(i):
        barrier.wait()
        return send(service, raw=(b'{"i":%d}' % i) if different else RAW)
    with ThreadPoolExecutor(max_workers=4) as threads:
        responses = list(threads.map(submit, range(4)))
    successes = [r for r in responses if r.status_code == 202]
    assert len(successes) == (1 if different else 4)
    assert all(r.status_code in (202, 409) for r in responses)
    assert all(r.json() == successes[0].json() for r in successes)
    assert counts(service) == {'events': 1, 'deliveries': 1, 'attempts': 0}
    assert bucket(service)['token_balance'] == 9


def test_tenant_namespace_and_foreign_ids(service):
    register(service)
    register(service, tenant='beta')
    a = send(service).json()
    b = send(service, raw=b'{"beta": true}', tenant='beta').json()
    assert a['event_id'] != b['event_id']
    for path, foreign in [('events', a['event_id']), ('deliveries', a['deliveries'][0]['delivery_id'])]:
        foreign_response = service.client.get(f'/v1/{path}/{foreign}', headers=headers(service, 'beta'))
        unknown = service.client.get(f'/v1/{path}/{uuid4()}', headers=headers(service, 'beta'))
        assert foreign_response.status_code == unknown.status_code == 404
        assert foreign_response.json() == unknown.json()
        assert service.client.get(f'/v1/{path}/{foreign}').status_code == 401
    assert counts(service)['events'] == 2


def test_missing_endpoints_and_credentials(service):
    before = bucket(service)
    assert send(service).status_code == 422
    assert bucket(service) == before
    for path in ('events', 'endpoints'):
        assert service.client.post('/v1/' + path, json={}).status_code == 401
        response = service.client.post('/v1/' + path, json={}, headers={
            'Authorization': 'Bearer unknown-tenant'})
        assert response.status_code == 401
    assert counts(service) == {'events': 0, 'deliveries': 0, 'attempts': 0}


def test_trusted_aliases_and_endpoint_cap(service):
    assert register(service, 'https://evil.example').status_code == 422
    response = service.client.post('/v1/endpoints', headers=headers(service),
                                   json={'alias': 'primary', 'url': 'https://evil.example'})
    assert response.status_code == 422
    bindings = []
    for i in range(9):
        bindings.append(Binding(UUID(service.alpha), f'alias{i}', uuid4(),
                                f'https://trusted.example/{i}', 'test-secret-ref'))
    settings = replace(service.settings, bindings=tuple(bindings))
    with TestClient(create_app(settings)) as client:
        for i in range(8):
            assert client.post('/v1/endpoints', headers=headers(service), json={'alias': f'alias{i}'}).status_code == 201
        assert client.post('/v1/endpoints', headers=headers(service), json={'alias': 'alias8'}).status_code == 429
        assert client.post('/v1/endpoints', headers=headers(service), json={'alias': 'alias0'}).status_code == 200
        response = client.post('/v1/events', headers=headers(service), content=RAW)
        assert response.status_code == 202 and len(response.json()['deliveries']) == 8
    assert counts(service)['deliveries'] == 8


@pytest.mark.parametrize('global_limit', [False, True])
def test_final_slot_contention(service, global_limit):
    register(service)
    register(service, tenant='beta')
    settings = service.settings
    if global_limit:
        settings = replace(settings, global_cap=1)
    else:
        service.conn.execute('UPDATE tenants SET backlog_cap = 1')
    barrier = Barrier(2)
    with TestClient(create_app(settings)) as client:
        def submit(i):
            barrier.wait()
            tenant = 'beta' if global_limit and i else 'alpha'
            return client.post('/v1/events', headers=headers(service, tenant, str(i)), content=RAW)
        with ThreadPoolExecutor(max_workers=2) as threads:
            responses = list(threads.map(submit, range(2)))
        winner = next(i for i in range(2) if responses[i].status_code == 202)
        tenant = 'beta' if global_limit and winner else 'alpha'
        duplicate = client.post('/v1/events', headers=headers(service, tenant, str(winner)), content=RAW)
        assert duplicate.status_code == 202 and duplicate.json() == responses[winner].json()
    assert sorted(r.status_code for r in responses) == [202, 503 if global_limit else 429]
    rejected = next(r for r in responses if r.status_code != 202)
    assert rejected.json()['detail']['reason'] == ('global_backlog' if global_limit else 'tenant_backlog')
    assert counts(service) == {'events': 1, 'deliveries': 1, 'attempts': 0}


def test_delayed_ready_and_leased_count_toward_capacity(service):
    register(service)
    register(service, 'backup')
    send(service)
    service.conn.execute('UPDATE tenants SET backlog_cap = 3')
    service.conn.execute("UPDATE deliveries SET available_at = clock_timestamp() + interval '1 day'")
    service.conn.execute('''
        UPDATE deliveries SET state = 'leased', generation = 1, claim_count = 1,
                              lease_until = clock_timestamp() + interval '1 minute'
        WHERE id = (SELECT id FROM deliveries LIMIT 1)
    ''')
    assert send(service, key='second').status_code == 429
    assert counts(service)['deliveries'] == 2
    service.conn.execute("UPDATE deliveries SET state = 'dead', terminal_at = clock_timestamp(), lease_until = NULL")
    assert send(service, key='second').status_code == 202


def test_rollback_halfway_through_fanout_and_token_update(service):
    register(service)
    register(service, 'backup')
    before = bucket(service)
    # Fail on the second destination: alias order is backup, primary.
    service.conn.execute('''
        CREATE FUNCTION fail_second_delivery() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF EXISTS (SELECT 1 FROM deliveries WHERE event_id = NEW.event_id) THEN
                RAISE EXCEPTION 'injected second insert failure';
            END IF;
            RETURN NEW;
        END;
        $$;
        CREATE TRIGGER fail_second BEFORE INSERT ON deliveries
        FOR EACH ROW EXECUTE FUNCTION fail_second_delivery();
    ''')
    try:
        with pytest.raises(psycopg.errors.RaiseException):
            publish(service.app.state.pool, service.settings, UUID(service.alpha), 'rollback', RAW)
        assert counts(service) == {'events': 0, 'deliveries': 0, 'attempts': 0}
        assert bucket(service) == before
    finally:
        service.conn.execute('DROP TRIGGER fail_second ON deliveries; DROP FUNCTION fail_second_delivery()')
    # Also fail after the token UPDATE has run, so rollback of the debit is exercised.
    service.conn.execute('''
        CREATE FUNCTION fail_token() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected token update failure'; END; $$;
        CREATE TRIGGER fail_token AFTER UPDATE ON tenants FOR EACH ROW EXECUTE FUNCTION fail_token();
    ''')
    try:
        with pytest.raises(psycopg.errors.RaiseException):
            publish(service.app.state.pool, service.settings, UUID(service.alpha), 'rollback', RAW)
        assert counts(service) == {'events': 0, 'deliveries': 0, 'attempts': 0}
        assert bucket(service) == before
    finally:
        service.conn.execute('DROP TRIGGER fail_token ON tenants; DROP FUNCTION fail_token()')
    assert send(service, key='rollback').status_code == 202


def test_token_fractional_refill_and_burst(service):
    register(service)
    register(service, 'backup')
    service.conn.execute('''
        UPDATE tenants SET token_balance = 0.25, token_rate = 0.5,
                           last_refill = clock_timestamp() - interval '2 seconds' WHERE id = %s
    ''', (service.alpha,))
    before = bucket(service)
    response = send(service)
    assert response.status_code == 202
    after = bucket(service)
    expected = Decimal('0.25') + Decimal('0.5') * Decimal(str((after['last_refill'] - before['last_refill']).total_seconds())) - 1
    assert abs(after['token_balance'] - expected) < Decimal('0.000002')
    assert counts(service)['deliveries'] == 2  # One token, even for two destinations.
    service.conn.execute("UPDATE tenants SET last_refill = clock_timestamp() - interval '1 day'")
    assert send(service, key='burst').status_code == 202
    assert bucket(service)['token_balance'] == 9


def test_backward_clock_and_rate_rejection_do_not_charge(service):
    register(service)
    service.conn.execute("UPDATE tenants SET token_balance = 2, last_refill = clock_timestamp() + interval '1 hour'")
    before = bucket(service)
    assert send(service).status_code == 202
    assert bucket(service) == {'token_balance': Decimal(1), 'last_refill': before['last_refill']}
    assert send(service, key='two').status_code == 202
    exhausted = bucket(service)
    response = send(service, key='three')
    assert response.status_code == 429 and response.json()['detail']['reason'] == 'tenant_rate'
    assert int(response.headers['retry-after']) >= 1
    assert bucket(service) == exhausted
    assert send(service).status_code == 202  # Duplicate bypasses empty bucket.


def test_guard_and_pool_rejections(service):
    register(service)
    before = bucket(service)
    with service.conn.transaction():
        service.conn.execute('SELECT singleton FROM admission_guard FOR UPDATE')
        start = monotonic()
        response = send(service)
        assert monotonic() - start < 3
        assert response.status_code == 503 and response.json()['detail']['reason'] == 'guard_busy'
        assert response.headers['retry-after'] == '1'
        response = register(service, 'backup')
        assert response.status_code == 503 and response.json()['detail']['reason'] == 'guard_busy'
    with ExitStack() as stack:
        for _ in range(service.settings.pool_size):
            stack.enter_context(service.app.state.pool.connection(timeout=3))
        response = send(service)
        assert response.status_code == 503 and response.json()['detail']['reason'] == 'pool_busy'
    assert counts(service)['events'] == 0
    assert bucket(service) == before
    assert send(service).status_code == 202


def test_guard_waiter_sees_previous_commit(service):
    register(service)
    settings = replace(service.settings, lock_timeout_ms=2000)
    with TestClient(create_app(settings)) as client:
        with ThreadPoolExecutor(max_workers=1) as executor:
            with service.conn.transaction():
                service.conn.execute('SELECT singleton FROM admission_guard FOR UPDATE')
                # Exhaust the bucket in the independent holder's uncommitted transaction.
                service.conn.execute("UPDATE tenants SET token_balance = 0, last_refill = clock_timestamp() + interval '1 hour'")
                pending = executor.submit(client.post, '/v1/events', headers=headers(service), content=RAW)
                end = monotonic() + 1
                while monotonic() < end:
                    waiting = service.conn.execute('''
                        SELECT count(*) AS n FROM pg_stat_activity
                        WHERE datname = current_database() AND wait_event_type = 'Lock'
                    ''').fetchone()['n']
                    if waiting:
                        break
                    sleep(0.01)
                assert waiting == 1
            response = pending.result()
            assert response.status_code == 429 and response.json()['detail']['reason'] == 'tenant_rate'
    assert counts(service)['events'] == 0
