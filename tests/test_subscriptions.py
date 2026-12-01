import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier
from uuid import UUID, uuid4

import psycopg
import pytest
from fastapi.testclient import TestClient

from app.api import create_app
from app.intake import register_endpoint
from app.policy import Outcome
from app.queue_store import claim_one, settle
from scripts.subscription_demo import demonstrate
from tests.test_intake import RAW, bucket, counts, headers, register, send


def subscribe(service, alias='primary', event_types=('order.created',), tenant='alpha'):
    return service.client.post('/v1/endpoints', headers=headers(service, tenant),
                               json={'alias': alias, 'event_types': list(event_types)})


def test_demo_routing_and_exact_bytes(service):
    service.client.headers.update(headers(service))
    demonstrate(service.client, service.conn)


def test_legacy_requests_case_sensitive_matching_and_tenant_isolation(service):
    assert subscribe(service).status_code == 201
    assert subscribe(service, tenant='beta', event_types=['Order.Created']).status_code == 201
    assert send(service, raw=b'{"type":"Order.Created"}').json()['detail']['reason'] == 'no_matching_endpoints'
    assert send(service).json()['detail']['reason'] == 'no_matching_endpoints'
    assert register(service, 'audit').status_code == 201
    assert subscribe(service, 'audit', ['*']).status_code == 200
    for raw in (RAW, b'{"type":"Order.Created"}'):
        result = send(service, key=raw.decode(), raw=raw) if raw != RAW else send(service)
        assert result.status_code == 202
        assert [d['alias'] for d in result.json()['deliveries']] == ['audit']
    result = send(service, tenant='beta', raw=b'{"type":"Order.Created"}')
    assert result.status_code == 202
    assert [d['alias'] for d in result.json()['deliveries']] == ['primary']
    assert service.conn.execute('''SELECT count(*) AS n FROM deliveries d JOIN endpoints e ON e.id = d.endpoint_id
                                   WHERE d.tenant_id <> e.tenant_id''').fetchone()['n'] == 0


def test_no_matches_preserve_bucket_and_leave_key_unused(service):
    before = bucket(service)
    assert send(service).json()['detail']['reason'] == 'no_endpoints'
    subscribe(service)
    for raw in (RAW, b'{"type":"other"}'):
        response = send(service, raw=raw)
        assert response.status_code == 422 and response.json()['detail']['reason'] == 'no_matching_endpoints'
    assert counts(service) == {'events': 0, 'deliveries': 0, 'attempts': 0}
    assert bucket(service) == before
    assert send(service, raw=b'{"type":"order.created"}').status_code == 202


@pytest.mark.parametrize('value', [None, '*', 1, {}, [], ['a', 'a'], ['*', 'a'], ['*', '*'],
                                  [''], ['a' * 65], ['_a'], ['a b'], ['a\n'], ['é'], ['a*'],
                                  [None], [True], [1], [[]], [{}], [str(i) for i in range(17)]])
def test_invalid_subscriptions(service, value):
    response = service.client.post('/v1/endpoints', headers=headers(service),
                                   json={'alias': 'primary', 'event_types': value})
    assert response.status_code == 422 and response.json()['detail']['reason'] == 'invalid_event_types'
    for table in ('endpoints', 'subscriptions'):
        assert service.conn.execute('SELECT count(*) AS n FROM ' + table).fetchone()['n'] == 0


@pytest.mark.parametrize('value', [None, True, 1, [], {}, '', '*', 'a' * 65, '.a', 'a b', 'a\n', 'é'])
def test_invalid_new_event_types(service, value):
    register(service)
    before = bucket(service)
    response = send(service, raw=json.dumps({'type': value}).encode())
    assert response.status_code == 422 and response.json()['detail']['reason'] == 'invalid_event_type'
    assert counts(service) == {'events': 0, 'deliveries': 0, 'attempts': 0}
    assert bucket(service) == before


def test_subscription_set_identity_bounds_and_unknown_fields(service):
    values = ['a', 'A', '0._-', 'Z' * 64] + [f'event{i}' for i in range(12)]
    first = subscribe(service, event_types=values)
    assert first.status_code == 201
    repeated = subscribe(service, event_types=reversed(values))
    assert repeated.status_code == 200 and repeated.json() == first.json()
    for values in (['different'], ['*']):
        result = subscribe(service, event_types=values)
        assert result.status_code == 409
        assert result.json()['detail']['reason'] == 'immutable_subscriptions_mismatch'
    assert register(service).status_code == 409
    result = service.client.post('/v1/endpoints', headers=headers(service), json={
        'alias': 'backup', 'event_types': ['a'], 'tenant_id': service.beta})
    assert result.status_code == 422
    for i, value in enumerate(('a', 'A', '0._-', 'Z' * 64)):
        assert send(service, key=str(i), raw=json.dumps({'type': value}).encode()).status_code == 202


@pytest.mark.parametrize('global_limit', [False, True])
def test_matching_fanout_capacity_and_frozen_receipt(service, global_limit):
    subscribe(service)
    subscribe(service, 'backup', ['other'])
    settings = replace(service.settings, global_cap=1) if global_limit else service.settings
    if not global_limit:
        service.conn.execute('UPDATE tenants SET backlog_cap = 1')
    raw = b'{ "type": "order.created" }\n'
    with TestClient(create_app(settings)) as client:
        first = client.post('/v1/events', headers=headers(service), content=raw)
        assert first.status_code == 202 and len(first.json()['deliveries']) == 1
        subscribe(service, 'audit')
        before = bucket(service)
        duplicate = client.post('/v1/events', headers=headers(service), content=raw)
        assert duplicate.status_code == 202 and duplicate.json() == first.json()
        conflict = client.post('/v1/events', headers=headers(service), content=b'{"type":null}')
        assert conflict.status_code == 409 and conflict.json()['detail']['reason'] == 'idempotency_conflict'
        result = client.post('/v1/events', headers=headers(service, key='new'), content=raw)
        assert result.status_code == (503 if global_limit else 429)
        assert bucket(service) == before
    assert counts(service)['deliveries'] == 1


def test_registration_subscriptions_rollback(service):
    service.conn.execute('''
        CREATE FUNCTION fail_subscription() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.event_type = 'b' THEN RAISE EXCEPTION 'injected subscription failure'; END IF;
            RETURN NEW;
        END; $$;
        CREATE TRIGGER fail_subscription BEFORE INSERT ON subscriptions
            FOR EACH ROW EXECUTE FUNCTION fail_subscription();
    ''')
    try:
        with pytest.raises(psycopg.errors.RaiseException, match='injected subscription failure'):
            register_endpoint(service.app.state.pool, service.settings, UUID(service.alpha), 'primary', ['a', 'b'])
        for table in ('endpoints', 'subscriptions'):
            assert service.conn.execute('SELECT count(*) AS n FROM ' + table).fetchone()['n'] == 0
    finally:
        service.conn.execute('DROP TRIGGER fail_subscription ON subscriptions; DROP FUNCTION fail_subscription()')
    assert subscribe(service, event_types=['a', 'b']).status_code == 201


def test_subscription_constraints(service):
    endpoint = subscribe(service).json()['endpoint_id']
    for tenant, value, error in ((service.beta, '*', psycopg.errors.ForeignKeyViolation),
                                 (service.alpha, 'order.created', psycopg.errors.UniqueViolation),
                                 (service.alpha, 'a\n', psycopg.errors.CheckViolation),
                                 (service.alpha, 'é', psycopg.errors.CheckViolation)):
        with pytest.raises(error):
            service.conn.execute('INSERT INTO subscriptions VALUES (%s, %s, %s)', (tenant, endpoint, value))
    for statement in ('UPDATE subscriptions SET event_type = event_type', 'DELETE FROM subscriptions'):
        with pytest.raises(psycopg.errors.RaiseException, match='immutable row'):
            service.conn.execute(statement)


def test_concurrent_registration_and_publication(service):
    subscribe(service)
    barrier = Barrier(2)
    def activate():
        barrier.wait()
        return subscribe(service, 'backup')
    def submit():
        barrier.wait()
        return send(service, raw=b'{"type":"order.created"}')
    with ThreadPoolExecutor(max_workers=2) as threads:
        registration, publication = threads.submit(activate), threads.submit(submit)
        assert registration.result().status_code == 201
        first = publication.result()
    assert first.status_code == 202
    assert [d['alias'] for d in first.json()['deliveries']] in (['primary'], ['backup', 'primary'])
    assert send(service, raw=b'{"type":"order.created"}').json() == first.json()
    assert len(send(service, key='next', raw=b'{"type":"order.created"}').json()['deliveries']) == 2


def test_migration_backfills_preserves_history_and_legacy_duplicate(service):
    register(service)
    register(service, tenant='beta')
    original = send(service).json()
    claim = claim_one(service.conn, service.settings)
    assert settle(service.conn, claim, Outcome('success', 'http_204', 204), service.settings)
    # Pre-extension events could contain any type value, including null.
    legacy_id, raw = uuid4(), b'{"type": null}'
    service.conn.execute('''INSERT INTO events VALUES (%s, %s, 'legacy', %s, %s, clock_timestamp())''',
                         (legacy_id, service.alpha, hashlib.sha256(raw).digest(), raw))
    service.conn.execute('''
        INSERT INTO deliveries (id, tenant_id, event_id, endpoint_id, available_at, created_at, deadline)
        SELECT %s, tenant_id, %s, endpoint_id, available_at, created_at, deadline FROM deliveries
    ''', (uuid4(), legacy_id))
    tables = ('endpoints', 'events', 'deliveries', 'attempts', 'replays', 'tenants')
    before = {t: service.conn.execute('SELECT * FROM ' + t + ' ORDER BY 1, 2').fetchall() for t in tables}
    # This is the disposable test database only: recreate the pre-extension schema state.
    service.conn.execute('DROP TABLE subscriptions')
    assert service.client.get('/readyz').status_code == 503
    migration = Path('sql/migrate_subscriptions.sql').read_text()
    with pytest.raises(psycopg.errors.DivisionByZero):
        service.conn.execute(migration.replace('COMMIT;', 'SELECT 1 / 0; COMMIT;'))
    service.conn.execute('ROLLBACK')
    assert service.conn.execute("SELECT to_regclass('subscriptions') AS t").fetchone()['t'] is None
    service.conn.execute(migration)
    assert service.client.get('/readyz').status_code == 200
    assert {t: service.conn.execute('SELECT * FROM ' + t + ' ORDER BY 1, 2').fetchall() for t in tables} == before
    rows = service.conn.execute('SELECT event_type FROM subscriptions').fetchall()
    assert rows == [{'event_type': '*'}, {'event_type': '*'}]
    assert register(service).status_code == 200
    assert send(service).json() == original
    duplicate = send(service, key='legacy', raw=raw)
    assert duplicate.status_code == 202 and duplicate.json()['event_id'] == str(legacy_id)
    assert len(duplicate.json()['deliveries']) == 1
    assert send(service, key='legacy', raw=b'{"type":true}').status_code == 409
    assert send(service, key='new-invalid', raw=raw).status_code == 422
    assert send(service, key='new-valid', raw=b'{"type":"any.type"}').status_code == 202
    with pytest.raises(psycopg.errors.RaiseException, match='immutable row'):
        service.conn.execute('DELETE FROM subscriptions')
    with pytest.raises(psycopg.errors.DuplicateTable):
        service.conn.execute(migration)
    service.conn.execute('ROLLBACK')
    assert service.conn.execute('SELECT event_type FROM subscriptions').fetchall() == rows
