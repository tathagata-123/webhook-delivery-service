import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import replace
from decimal import Decimal
from time import monotonic, sleep

import psycopg
import pytest

from app.policy import http_outcome
from app.queue_store import claim_one, settle
from tests.helpers import RAW, bucket, counts, create, open_service, send


def race(service, *actions, held_sql=None, **overrides):
    # Hold the guard until every request is observably waiting on its own backend.
    settings = replace(service.settings, lock_timeout_ms=3000, pool_timeout=3, **overrides)
    with open_service(settings, service.conn) as concurrent, ThreadPoolExecutor(max_workers=len(actions)) as threads:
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


def snapshot(service, **observations):
    # Captured by pytest normally. The ingestion experiment retains these JSON lines.
    events = service.conn.execute('''SELECT id, idempotency_key, accepted_at, octet_length(raw_payload) AS bytes,
        encode(sha256(raw_payload), 'hex') AS digest FROM events''').fetchall()
    deliveries = service.conn.execute('SELECT * FROM deliveries ORDER BY endpoint_id').fetchall()
    print('\n' + json.dumps(dict(observations, events=events, deliveries=deliveries, quota=bucket(service)), default=str))


@pytest.mark.parametrize('different', [False, True])
def test_parallel_duplicate_bodies(service, different):
    before = bucket(service)
    other = create(service, 'other', event_types=['other']).json()['endpoint_id']
    rejected = send(service)
    snapshot(service, before=before, nonmatch=other, rejected=rejected.json(), status=rejected.status_code)
    assert rejected.status_code == 422 and bucket(service) == before and counts(service)['events'] == 0
    exact = create(service, event_types=['order_created']).json()['endpoint_id']
    wildcard = create(service, 'audit').json()['endpoint_id']
    second = RAW.rstrip() if different else RAW
    responses = race(service, send, lambda s: send(s, raw=second))
    charged = bucket(service)
    snapshot(service, different=different, exact=exact, wildcard=wildcard,
             responses=[(r.status_code, r.json()) for r in responses])
    assert sorted(r.status_code for r in responses) == [202, 409 if different else 202]
    winner = int(responses[0].status_code != 202)
    first = responses[winner].json()
    assert responses[1-winner].json() == ({'detail': 'idempotency_conflict'} if different else first)
    assert first['deliveries'] == service.conn.execute('''
        SELECT id::text AS delivery_id, endpoint_id::text FROM deliveries WHERE event_id=%s ORDER BY endpoint_id
    ''', (first['event_id'],)).fetchall()
    later = create(service, 'later').json()['endpoint_id']
    duplicate = send(service, raw=(RAW, second)[winner])
    snapshot(service, original=first, later=later, duplicate=duplicate.json(), status=duplicate.status_code)
    assert duplicate.status_code == 202 and duplicate.json() == first
    assert [d['endpoint_id'] for d in first['deliveries']] == sorted([exact, wildcard])
    assert counts(service) == {'events': 1, 'deliveries': 2, 'attempts': 0}
    assert bucket(service) == charged and charged['token_balance'] == before['token_balance'] - 1


def test_concurrent_creation_and_publication(service):
    primary = create(service).json()['endpoint_id']
    creation, first = race(service, lambda s: create(s, 'backup', event_types=['order_created']), send)
    assert creation.status_code == 201 and first.status_code == 202
    both = sorted([primary, creation.json()['endpoint_id']])
    assert [d['endpoint_id'] for d in first.json()['deliveries']] in ([primary], both)
    assert send(service).json() == first.json()
    assert [d['endpoint_id'] for d in send(service, key='next').json()['deliveries']] == both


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
    snapshot(service, global_limit=global_limit, responses=[(r.status_code, r.json()) for r in responses])
    assert sorted(r.status_code for r in responses) == [202, 503 if global_limit else 429]
    rejected = next(r for r in responses if r.status_code != 202)
    assert rejected.json()['detail'] == ('global_backlog' if global_limit else 'tenant_backlog')
    assert counts(service) == {'events': 1, 'deliveries': 1, 'attempts': 0}


def test_delayed_ready_and_leased_count_toward_capacity(service, conn, settings):
    create(service)
    create(service, 'backup')
    send(service)
    conn.execute('UPDATE tenants SET backlog_cap = 3')
    leased = claim_one(conn, settings)
    retry = claim_one(conn, settings)
    assert settle(conn, retry, http_outcome(503), settings, uniform=lambda low, high: high)
    assert send(service, key='second').status_code == 429
    assert counts(service)['deliveries'] == 2
    assert settle(conn, leased, http_outcome(400), settings)
    assert send(service, key='second').status_code == 202


@pytest.mark.parametrize('global_limit', [False, True])
def test_matching_fanout_capacity_and_frozen_receipt(conn, settings, global_limit):
    if not global_limit:
        conn.execute('UPDATE tenants SET backlog_cap = 2')
    with open_service(replace(settings, global_cap=2 if global_limit else 10), conn) as service:
        create(service, event_types=['order_created'])
        create(service, 'backup', event_types=['other'])
        first = send(service)
        assert first.status_code == 202 and len(first.json()['deliveries']) == 1
        create(service, 'audit')
        before = bucket(service)
        full = send(service, key='new')
        assert full.status_code == (503 if global_limit else 429) and full.headers['retry-after'] == '1'
        assert bucket(service) == before and counts(service)['deliveries'] == 1
        assert send(service, key='new', raw=b'{"type":"audit_only"}').status_code == 202
        charged = bucket(service)
        assert send(service).json() == first.json()
        assert send(service, raw=b'{"type":null}').status_code == 409
        assert bucket(service) == charged and counts(service)['deliveries'] == 2


@pytest.mark.parametrize('table,condition', [
    ('deliveries', 'EXISTS (SELECT FROM deliveries WHERE event_id = NEW.event_id)'),
    ('tenants', 'NEW.token_balance < OLD.token_balance')])
def test_fanout_and_debit_rollback(service, conn, table, condition):
    create(service)
    create(service, 'backup')
    before = bucket(service)
    operation = 'BEFORE INSERT' if table == 'deliveries' else 'AFTER UPDATE'
    conn.execute(f"""
        CREATE FUNCTION fail_write() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF {condition} THEN RAISE EXCEPTION 'injected failure'; END IF;
            RETURN NEW;
        END; $$;
        CREATE TRIGGER fail_write {operation} ON {table} FOR EACH ROW EXECUTE FUNCTION fail_write();
    """)
    try:
        with pytest.raises(psycopg.errors.RaiseException, match='injected failure'):
            try:
                send(service)
            finally:
                snapshot(service, injected=table, before=before)
        assert counts(service) == {'events': 0, 'deliveries': 0, 'attempts': 0}
        assert bucket(service) == before
    finally:
        conn.execute(f'DROP TRIGGER fail_write ON {table}; DROP FUNCTION fail_write()')
    assert len(send(service).json()['deliveries']) == 2


def test_token_fractional_refill_and_burst(service):
    create(service)
    create(service, 'backup')
    service.conn.execute('''
        UPDATE tenants SET token_balance = 0.25, token_rate = 0.5,
                           last_refill = clock_timestamp() - interval '2 seconds' WHERE id = %s
    ''', (service.alpha,))
    before = bucket(service)
    assert send(service).status_code == 202
    after = bucket(service)
    elapsed = (after['last_refill'] - before['last_refill']).total_seconds()
    expected = before['token_balance'] + Decimal('0.5') * Decimal(str(elapsed)) - 1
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
        for response in (send(service), create(service, 'backup')):
            assert response.status_code == 503 and response.json()['detail'] == 'database_unavailable'
            assert response.headers['retry-after'] == '1'
        assert monotonic() - start < 3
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
