from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from copy import copy
from dataclasses import replace
from decimal import Decimal
from time import monotonic, sleep
from uuid import uuid4

import psycopg
import pytest
from fastapi.testclient import TestClient

from app.api import create_app


RAW = b'{ "type": "order_created", "n": 1 }\n'


def headers(service, tenant='alpha', key='one'):
    return {'Authorization': 'Bearer ' + service.tokens[tenant],
            'Content-Type': 'application/json', 'Idempotency-Key': key}


def create(service, slug='primary', tenant='alpha', event_types=('*',)):
    url = f'http://receiver:9000/hooks/{getattr(service, tenant)}/{slug}'
    return service.client.post('/v1/endpoints', headers=headers(service, tenant),
                               json={'url': url, 'event_types': event_types})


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
    ids = sorted(create(service, slug).json()['endpoint_id'] for slug in ('primary', 'backup'))
    service.conn.execute("UPDATE tenants SET backlog_cap = 2, last_refill = clock_timestamp() + interval '1 hour'")
    first = send(service)
    assert first.status_code == 202
    assert set(first.json()) == {'event_id', 'accepted_at', 'deliveries'}
    assert [d['endpoint_id'] for d in first.json()['deliveries']] == ids
    assert all(set(d) == {'endpoint_id', 'delivery_id'} for d in first.json()['deliveries'])
    charged = bucket(service)
    assert charged['token_balance'] == 9
    assert create(service, 'audit').status_code == 201
    assert send(service).json() == first.json()
    assert bucket(service) == charged
    conflict = send(service, raw=RAW.rstrip())
    assert conflict.status_code == 409
    full = send(service, key='two')
    assert full.status_code == 429 and full.json()['detail'] == 'tenant_backlog'
    assert full.headers['retry-after'] == '1'
    assert bucket(service) == charged
    assert counts(service) == {'events': 1, 'deliveries': 2, 'attempts': 0}
    event = service.conn.execute('SELECT * FROM events').fetchone()
    assert event['raw_payload'] == RAW
    assert event['accepted_at'].tzinfo is not None
    status = service.client.get('/v1/events/' + first.json()['event_id'], headers=headers(service))
    destinations = status.json()['deliveries']
    assert [d['endpoint_id'] for d in destinations] == ids
    assert all(d['state'] == 'ready' and d['claim_count'] == 0 for d in destinations)
    delivery_id = first.json()['deliveries'][0]['delivery_id']
    detail = service.client.get('/v1/deliveries/' + delivery_id, headers=headers(service)).json()
    assert set(detail) == {'id', 'event_id', 'endpoint_id', 'state', 'claim_count', 'created_at',
                           'available_at', 'deadline', 'lease_until', 'terminal_at', 'last_status', 'last_outcome'}
    assert (detail['state'], detail['claim_count']) == ('ready', 0)
    assert detail['id'] == delivery_id and detail['event_id'] == first.json()['event_id']
    assert detail['endpoint_id'] == destinations[0]['endpoint_id']


def race(service, *actions, held_sql=None, **overrides):
    # Hold the guard until every request is observably waiting on its own backend.
    settings = replace(service.settings, lock_timeout_ms=3000, pool_timeout=3, **overrides)
    with TestClient(create_app(settings)) as client, ThreadPoolExecutor(max_workers=len(actions)) as threads:
        concurrent = copy(service)
        concurrent.client = client
        with psycopg.connect(settings.database_url) as holder:
            holder.execute('SELECT singleton FROM admission_guard FOR UPDATE')
            if held_sql:
                holder.execute(held_sql)
            futures = [threads.submit(action, concurrent) for action in actions]
            end = monotonic() + 2
            while monotonic() < end:
                waiting = service.conn.execute('''
                    SELECT count(DISTINCT pid) AS n FROM pg_stat_activity
                    WHERE datname = current_database() AND wait_event_type = 'Lock'
                      AND query LIKE 'SELECT singleton FROM admission_guard FOR UPDATE%'
                ''').fetchone()['n']
                if waiting == len(actions):
                    break
                sleep(0.01)
            assert waiting == len(actions)
        return [future.result() for future in futures]


@pytest.mark.parametrize('different', [False, True])
def test_parallel_duplicate_bodies(service, different):
    create(service)
    service.conn.execute("UPDATE tenants SET last_refill = clock_timestamp() + interval '1 hour'")
    responses = race(service, send, lambda s: send(s, raw=RAW.rstrip() if different else RAW))
    assert sorted(r.status_code for r in responses) == [202, 409 if different else 202]
    if not different:
        assert responses[0].json() == responses[1].json()
    assert counts(service) == {'events': 1, 'deliveries': 1, 'attempts': 0}
    assert bucket(service)['token_balance'] == 9


def test_tenant_namespace_and_foreign_ids(service):
    create(service)
    create(service, tenant='beta')
    a = send(service).json()
    b = send(service, raw=b'{"type":"order_created","tenant_id":"alpha"}', tenant='beta').json()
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


def test_endpoint_cap_race_and_duplicate_priority(service):
    service.conn.execute('UPDATE tenants SET endpoint_cap = 1')
    results = race(service, create, lambda s: create(s, 'backup'))
    assert sorted(r.status_code for r in results) == [201, 429]
    winner = 'primary' if results[0].status_code == 201 else 'backup'
    assert create(service, winner, event_types=['other']).status_code == 409
    assert send(service).status_code == 202
    assert counts(service)['deliveries'] == 1


@pytest.mark.parametrize('global_limit', [False, True])
def test_final_slot_contention(service, global_limit):
    create(service)
    create(service, tenant='beta')
    if not global_limit:
        service.conn.execute('UPDATE tenants SET backlog_cap = 1')
    tenant = 'beta' if global_limit else 'alpha'
    responses = race(service, send, lambda s: send(s, key='two', tenant=tenant),
                     global_cap=1 if global_limit else 2)
    assert sorted(r.status_code for r in responses) == [202, 503 if global_limit else 429]
    rejected = next(r for r in responses if r.status_code != 202)
    assert rejected.json()['detail'] == ('global_backlog' if global_limit else 'tenant_backlog')
    assert counts(service) == {'events': 1, 'deliveries': 1, 'attempts': 0}


def test_delayed_ready_and_leased_count_toward_capacity(service):
    create(service)
    create(service, 'backup')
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
    create(service)
    create(service, 'backup')
    before = bucket(service)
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
            send(service, key='rollback')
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
            send(service, key='rollback')
        assert counts(service) == {'events': 0, 'deliveries': 0, 'attempts': 0}
        assert bucket(service) == before
    finally:
        service.conn.execute('DROP TRIGGER fail_token ON tenants; DROP FUNCTION fail_token()')
    assert send(service, key='rollback').status_code == 202


def test_token_fractional_refill_and_burst(service):
    create(service)
    create(service, 'backup')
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
    create(service)
    service.conn.execute("UPDATE tenants SET token_balance = 2, last_refill = clock_timestamp() + interval '1 hour'")
    before = bucket(service)
    assert send(service).status_code == 202
    assert bucket(service) == {'token_balance': Decimal(1), 'last_refill': before['last_refill']}
    assert send(service, key='two').status_code == 202
    exhausted = bucket(service)
    response = send(service, key='three')
    assert response.status_code == 429 and response.json()['detail'] == 'tenant_rate'
    assert int(response.headers['retry-after']) >= 1
    assert bucket(service) == exhausted
    assert send(service).status_code == 202  # Duplicate bypasses empty bucket.


def test_guard_and_pool_rejections(service):
    create(service)
    before = bucket(service)
    with service.conn.transaction():
        service.conn.execute('SELECT singleton FROM admission_guard FOR UPDATE')
        start = monotonic()
        response = send(service)
        assert monotonic() - start < 3
        assert response.status_code == 503 and response.json()['detail'] == 'database_unavailable'
        assert response.headers['retry-after'] == '1'
        response = create(service, 'backup')
        assert response.status_code == 503 and response.json()['detail'] == 'database_unavailable'
    with ExitStack() as stack:
        for _ in range(service.settings.pool_size):
            stack.enter_context(service.app.state.pool.connection(timeout=3))
        response = send(service)
        assert response.status_code == 503 and response.json()['detail'] == 'database_unavailable'
    assert counts(service)['events'] == 0
    assert bucket(service) == before
    assert send(service).status_code == 202


def test_guard_waiter_sees_previous_commit(service):
    create(service)
    response, = race(service, send, held_sql='''
        UPDATE tenants SET token_balance = 0, last_refill = clock_timestamp() + interval '1 hour'
    ''')
    assert response.status_code == 429 and response.json()['detail'] == 'tenant_rate'
    assert counts(service)['events'] == 0


def test_missing_guard_fails_closed(service):
    create(service)
    service.conn.execute('DELETE FROM admission_guard')
    for response in (create(service, 'backup'), send(service), service.client.get('/readyz')):
        assert response.status_code == 503
    assert service.conn.execute('SELECT count(*) AS n FROM endpoints').fetchone()['n'] == 1
    assert counts(service)['events'] == 0


def test_lost_acceptance_reply_resolved_with_same_key(service, monkeypatch):
    create(service)
    pool = service.app.state.pool
    connection = pool.connection

    @contextmanager
    def lose_reply():
        with connection() as conn:
            yield conn
        raise psycopg.OperationalError('injected lost commit reply')

    with monkeypatch.context() as patch:
        patch.setattr(pool, 'connection', lose_reply)
        assert send(service).status_code == 503
    original = service.conn.execute('SELECT id FROM events').fetchone()
    assert send(service).json()['event_id'] == str(original['id'])
    assert counts(service)['events'] == 1 and bucket(service)['token_balance'] == 9
