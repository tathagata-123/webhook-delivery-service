import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import replace
from decimal import Decimal
from math import ceil
from time import monotonic

import psycopg
import pytest

from app.dispatcher import open_scheduler
from app.policy import http_outcome
from app.queue_store import claim_one, settle
from tests.helpers import RAW, checked_backlog, bucket, counts, create, open_service, send, wait_for_locks


def race(service, *actions, held_sql=None, hold_global=False, **overrides):
    settings = replace(service.settings, lock_timeout_ms=3000, pool_timeout=3, **overrides)
    with open_service(settings, service.conn) as concurrent, ThreadPoolExecutor(max_workers=len(actions)) as threads:
        with psycopg.connect(settings.database_url) as holder:
            if hold_global:
                # Independent tenants must both reach the late reservation.
                holder.execute('SELECT singleton FROM admission_guard FOR UPDATE')
            else:
                holder.execute('SELECT id FROM tenants WHERE id = %s FOR UPDATE', (service.alpha,))
            if held_sql:
                holder.execute(held_sql)
            futures = [threads.submit(action, concurrent) for action in actions]
            wait_for_locks(service.conn, len(actions))
        return [future.result(timeout=5) for future in futures]


def test_beta_commits_while_alpha_waits_for_its_tenant(service, conn, settings):
    assert create(service).status_code == 201
    settings = replace(settings, lock_timeout_ms=3000, pool_timeout=3)
    with open_service(settings, conn) as concurrent, ThreadPoolExecutor(1) as threads:
        with psycopg.connect(settings.database_url) as holder:
            holder.execute('SELECT id FROM tenants WHERE id = %s FOR UPDATE', (service.alpha,))
            alpha = threads.submit(send, concurrent)
            waiter, = wait_for_locks(conn, 1)
            assert holder.info.backend_pid in waiter['blockers']
            assert create(concurrent, tenant='beta').status_code == 201
            beta = send(concurrent, tenant='beta')
            assert beta.status_code == 202
            assert conn.execute('SELECT tenant_id::text FROM events').fetchall() == [{'tenant_id': service.beta}]
            assert checked_backlog(conn) == 1 and not alpha.done()
        assert alpha.result(timeout=5).status_code == 202
    assert checked_backlog(conn) == 2


def snapshot(service, **observations):
    # The ingestion and overload experiments save these snapshots as JSON Lines.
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
    assert checked_backlog(service.conn) == 2


def test_concurrent_creation_and_publication(service):
    primary = create(service).json()['endpoint_id']
    creation, first = race(service, lambda s: create(s, 'backup', event_types=['order_created']), send)
    assert creation.status_code == 201 and first.status_code == 202
    both = sorted([primary, creation.json()['endpoint_id']])
    assert [d['endpoint_id'] for d in first.json()['deliveries']] in ([primary], both)
    assert send(service).json() == first.json()
    assert [d['endpoint_id'] for d in send(service, key='next').json()['deliveries']] == both


def test_publisher_sees_subscription_committed_by_previous_holder(service):
    response, = race(service, send, held_sql="""
        WITH registered AS (
            INSERT INTO endpoints (id, tenant_id, receiver_url)
            SELECT gen_random_uuid(), id, 'http://receiver:9000/hooks/' || id || '/new'
            FROM tenants WHERE name = 'alpha' RETURNING tenant_id, id
        )
        INSERT INTO subscriptions SELECT tenant_id, id, 'order_created' FROM registered
    """)
    assert response.status_code == 202
    assert send(service).json() == response.json()
    assert checked_backlog(service.conn) == 1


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
    before = service.conn.execute('SELECT name, token_balance, last_refill FROM tenants ORDER BY name').fetchall()
    if not global_limit:
        service.conn.execute('UPDATE tenants SET backlog_cap = 1')
    tenant = 'beta' if global_limit else 'alpha'
    responses = race(service, send, lambda s: send(s, key='two', tenant=tenant),
                     hold_global=global_limit, global_cap=1 if global_limit else 2)
    snapshot(service, global_limit=global_limit, responses=[(r.status_code, r.json()) for r in responses])
    assert sorted(r.status_code for r in responses) == [202, 503 if global_limit else 429]
    rejected = next(r for r in responses if r.status_code != 202)
    assert rejected.json()['detail'] == ('global_backlog' if global_limit else 'tenant_backlog')
    assert rejected.headers['retry-after'] == '1'
    assert counts(service) == {'events': 1, 'deliveries': 1, 'attempts': 0}
    assert checked_backlog(service.conn) == 1
    winner = 0 if responses[0].status_code == 202 else 1
    event = service.conn.execute('SELECT idempotency_key, name FROM events JOIN tenants ON tenant_id=tenants.id').fetchone()
    assert event == {'idempotency_key': ('one', 'two')[winner], 'name': ('alpha', tenant)[winner]}
    after = service.conn.execute('SELECT name, token_balance, last_refill FROM tenants ORDER BY name').fetchall()
    for old, new in zip(before, after):
        if old['name'] == event['name']:
            assert new['token_balance'] == old['token_balance'] - 1
        else:
            assert old == new


def test_late_global_race_requires_room_for_every_destination(service, conn):
    for tenant in ('alpha', 'beta'):
        assert create(service, tenant=tenant).status_code == 201
        assert create(service, 'audit', tenant=tenant).status_code == 201
    # Both pass the early read with room for two. After one commits, only one slot remains.
    results = race(service, send, lambda s: send(s, tenant='beta'), hold_global=True, global_cap=3)
    assert sorted(r.status_code for r in results) == [202, 503]
    for tenant, result in zip(('alpha', 'beta'), results):
        row = conn.execute('SELECT token_balance, outstanding FROM tenants WHERE name=%s', (tenant,)).fetchone()
        if result.status_code == 202:
            assert len(result.json()['deliveries']) == 2
            assert row == {'token_balance': 9, 'outstanding': 2}
        else:
            assert result.json()['detail'] == 'global_backlog'
            assert row == {'token_balance': 10, 'outstanding': 0}
    assert counts(service) == {'events': 1, 'deliveries': 2, 'attempts': 0}
    assert checked_backlog(conn) == 2


def test_delayed_ready_and_leased_count_toward_capacity(service, conn, settings):
    create(service)
    create(service, 'backup')
    send(service)
    conn.execute('UPDATE tenants SET backlog_cap = 3')
    leased = claim_one(conn, settings)
    retry = claim_one(conn, settings)
    assert settle(conn, retry, http_outcome(503), settings, uniform=lambda low, high: high)
    assert checked_backlog(conn) == 2
    assert send(service, key='second').status_code == 429
    assert counts(service)['deliveries'] == 2
    assert settle(conn, leased, http_outcome(400), settings)
    assert checked_backlog(conn) == 1
    assert send(service, key='second').status_code == 202
    assert checked_backlog(conn) == 3


def test_publish_and_settle_same_tenant(conn, settings):
    settings = replace(settings, lock_timeout_ms=3000)
    with open_service(settings, conn) as service, open_scheduler(settings) as scheduler, ThreadPoolExecutor(2) as threads:
        assert create(service).status_code == 201
        assert send(service).status_code == 202
        claim = claim_one(scheduler, settings)
        with psycopg.connect(settings.database_url) as holder:
            holder.execute('SELECT singleton FROM admission_guard FOR UPDATE')
            publishing = threads.submit(send, service, 'two')
            publisher, = wait_for_locks(conn, 1)
            settling = threads.submit(settle, scheduler, claim, http_outcome(204), settings)
            waits = {r['pid']: r['blockers'] for r in wait_for_locks(conn, 2)}
            assert holder.info.backend_pid in waits[publisher['pid']]
            assert publisher['pid'] in waits[scheduler.info.backend_pid]
            assert checked_backlog(conn) == 1
        assert publishing.result(timeout=5).status_code == 202
        assert settling.result(timeout=5)
        assert counts(service) == {'events': 2, 'deliveries': 2, 'attempts': 1}
        assert checked_backlog(conn) == 1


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
        assert full.json()['detail'] == ('global_backlog' if global_limit else 'tenant_backlog')
        assert bucket(service) == before and counts(service)['deliveries'] == 1
        assert counts(service)['events'] == checked_backlog(conn) == 1
        assert send(service, key='new', raw=b'{"type":"audit_only"}').status_code == 202
        charged = bucket(service)
        assert send(service).json() == first.json()
        assert send(service, raw=b'{"type":null}').status_code == 409
        assert bucket(service) == charged and counts(service)['deliveries'] == 2
        assert checked_backlog(conn) == 2


@pytest.mark.parametrize('table,condition', [
    ('deliveries', 'EXISTS (SELECT FROM deliveries WHERE event_id = NEW.event_id)'),
    ('tenants', 'NEW.token_balance < OLD.token_balance'),
    ('admission_guard', 'NEW.outstanding > OLD.outstanding')])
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
        assert checked_backlog(conn) == 0
    finally:
        conn.execute(f'DROP TRIGGER fail_write ON {table}; DROP FUNCTION fail_write()')
    assert len(send(service).json()['deliveries']) == 2
    assert checked_backlog(conn) == 2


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
    start = service.conn.execute('SELECT clock_timestamp() AS t').fetchone()['t']
    response = send(service, key='three')
    stop = service.conn.execute('SELECT clock_timestamp() AS t').fetchone()['t']
    assert response.status_code == 429 and response.json()['detail'] == 'tenant_rate'
    # Refill cannot begin until the clock catches up, then 2 tokens/s requires another 0.5 s.
    hint = int(response.headers['retry-after'])
    refill = exhausted['last_refill']
    assert ceil((refill - stop).total_seconds() + 0.5) <= hint <= ceil((refill - start).total_seconds() + 0.5)
    assert bucket(service) == exhausted
    assert send(service).status_code == 202  # Duplicate bypasses empty bucket.


def test_backlog_precedes_rate_after_key_and_routing(conn, settings):
    with open_service(replace(settings, global_cap=1), conn) as service:
        create(service, event_types=['order_created'])
        original = send(service)
        assert original.status_code == 202
        conn.execute("""UPDATE tenants SET token_balance = 0, last_refill = clock_timestamp() + interval '1 hour'""")
        before = bucket(service)
        assert send(service).json() == original.json()
        assert send(service, raw=RAW.rstrip()).status_code == 409
        assert send(service, 'new', b'{"type":"other"}').status_code == 422
        assert send(service, 'new').json()['detail'] == 'global_backlog'
        conn.execute('UPDATE tenants SET backlog_cap = 1')
        assert send(service, 'new').json()['detail'] == 'tenant_backlog'
        assert bucket(service) == before and checked_backlog(conn) == 1


def test_guard_and_pool_rejections(service):
    create(service)
    before = bucket(service)
    with service.conn.transaction():
        service.conn.execute('SELECT id FROM tenants WHERE id = %s FOR UPDATE', (service.alpha,))
        start = monotonic()
        for response in (send(service), create(service, 'backup')):
            assert response.status_code == 503 and response.json()['detail'] == 'database_unavailable'
            assert response.headers['retry-after'] == '1'
        assert monotonic() - start < 3
    with service.conn.transaction():
        service.conn.execute('SELECT singleton FROM admission_guard FOR UPDATE')
        assert create(service, 'backup').status_code == 201
        response = send(service)
        assert response.status_code == 503 and response.json()['detail'] == 'database_unavailable'
        assert response.headers['retry-after'] == '1'
    with ExitStack() as stack:
        for _ in range(service.settings.pool_size):
            stack.enter_context(service.app.state.pool.connection(timeout=3))
        response = send(service)
        assert response.status_code == 503 and response.json()['detail'] == 'database_unavailable'
    assert counts(service)['events'] == 0
    assert bucket(service) == before
    assert checked_backlog(service.conn) == 0
    assert send(service).status_code == 202


def test_guard_waiter_sees_previous_commit(service):
    create(service)
    response, = race(service, send, held_sql='''
        UPDATE tenants SET token_balance = 0, last_refill = clock_timestamp() + interval '1 hour' WHERE name = 'alpha'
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
    assert checked_backlog(service.conn) == 1
