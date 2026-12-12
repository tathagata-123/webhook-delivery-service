from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier
from time import monotonic, sleep

import psycopg
import pytest
from psycopg.rows import dict_row

from app.policy import http_outcome
from app.queue_store import claim_one, settle, sweep
from tests.test_intake import headers, create, send


def accept(service, key='one', tenant='alpha'):
    if not service.conn.execute('SELECT 1 FROM endpoints WHERE tenant_id = %s', (getattr(service, tenant),)).fetchone():
        assert create(service, tenant=tenant).status_code == 201
    response = send(service, key=key, tenant=tenant)
    assert response.status_code == 202
    return response.json()['deliveries'][0]['delivery_id']


def delivery(service, id):
    return service.conn.execute('SELECT * FROM deliveries WHERE id = %s', (id,)).fetchone()


def expire(service, id):
    service.conn.execute('UPDATE deliveries SET lease_until = clock_timestamp() WHERE id = %s', (id,))


def test_two_sessions_race_one_claim(service):
    id = accept(service)
    barrier = Barrier(2)
    def claim():
        with psycopg.connect(service.settings.database_url, autocommit=True, row_factory=dict_row) as conn:
            barrier.wait()
            return claim_one(conn, service.settings)
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(claim) for _ in range(2)]
        claims = [future.result() for future in futures]
    assert sum(c is not None for c in claims) == 1
    row = delivery(service, id)
    assert (row['generation'], row['claim_count'], row['state']) == (1, 1, 'leased')
    assert service.conn.execute('SELECT count(*) AS n FROM attempts').fetchone()['n'] == 1


def test_skip_locked_and_fifo(service):
    first = accept(service)
    second = accept(service, key='two')
    with psycopg.connect(service.settings.database_url, autocommit=True, row_factory=dict_row) as other:
        with service.conn.transaction():
            service.conn.execute('SELECT id FROM deliveries WHERE id = %s FOR UPDATE', (first,))
            claim = claim_one(other, service.settings)
            assert str(claim.id) == second
        assert str(claim_one(other, service.settings).id) == first


def test_expiry_reclaim_and_stale_generation(service):
    id = accept(service)
    old = claim_one(service.conn, service.settings)
    expire(service, id)
    assert sweep(service.conn, service.settings, lambda *_: 0) == 1
    new = claim_one(service.conn, service.settings)
    assert new.generation == 2 and new.claim_number == 2
    newer_state = delivery(service, id)
    newer_attempt = service.conn.execute('SELECT * FROM attempts WHERE generation = 2').fetchone()
    assert not settle(service.conn, old, http_outcome(204), service.settings)
    assert delivery(service, id) == newer_state
    assert service.conn.execute('SELECT * FROM attempts WHERE generation = 2').fetchone() == newer_attempt
    assert newer_state['state'] == 'leased'
    attempts = service.conn.execute('SELECT * FROM attempts ORDER BY generation').fetchall()
    assert attempts[0]['outcome'] == 'lease_expired' and attempts[0]['finished_at'] is not None
    assert attempts[1]['finished_at'] is None
    assert settle(service.conn, new, http_outcome(204), service.settings)
    detail = service.client.get('/v1/deliveries/' + id, headers=headers(service)).json()
    assert detail['state'] == 'succeeded' and detail['claim_count'] == 2
    foreign = service.client.get('/v1/deliveries/' + id, headers=headers(service, 'beta'))
    assert foreign.status_code == 404
    # Receipts stay immutable after all lifecycle changes.
    assert send(service).json()['deliveries'][0]['delivery_id'] == id


def test_completion_after_expiry_before_reaping(service):
    id = accept(service)
    claim = claim_one(service.conn, service.settings)
    expire(service, id)  # Boundary is inclusive for expiry, exclusive for settlement.
    assert not settle(service.conn, claim, http_outcome(204), service.settings)
    assert delivery(service, id)['state'] == 'leased'
    assert service.conn.execute('SELECT finished_at FROM attempts').fetchone()['finished_at'] is None


def test_finalizer_transaction_started_before_expiry_but_lock_acquired_after(service):
    id = accept(service)
    settings = replace(service.settings, lease_seconds=0.5)
    claim = claim_one(service.conn, settings)
    with psycopg.connect(settings.database_url, autocommit=True, row_factory=dict_row) as finalizer:
        with ThreadPoolExecutor(max_workers=1) as executor:
            with service.conn.transaction():
                service.conn.execute('SELECT id FROM deliveries WHERE id = %s FOR UPDATE', (id,))
                future = executor.submit(settle, finalizer, claim, http_outcome(204), settings)
                end = monotonic() + 2
                while monotonic() < end:
                    row = service.conn.execute('''
                        SELECT wait_event_type, xact_start FROM pg_stat_activity WHERE pid = %s
                    ''', (finalizer.info.backend_pid,)).fetchone()
                    if row['wait_event_type'] == 'Lock':
                        break
                    sleep(0.005)
                assert row['wait_event_type'] == 'Lock' and row['xact_start'] < claim.lease_until
                # Deliberately hold the test's row lock across expiry. Production never sleeps in a tx.
                sleep(0.55)
            assert future.result(timeout=2) is False
    assert service.conn.execute('SELECT finished_at FROM attempts').fetchone()['finished_at'] is None
    assert sweep(service.conn, settings, lambda *_: 0) == 1


def test_last_claim_presend_crash_and_overdue_ready(service):
    id = accept(service)
    settings = replace(service.settings, max_claims=1)
    claim_one(service.conn, settings)  # Crash before calling HTTP still consumes a claim.
    expire(service, id)
    assert sweep(service.conn, settings) == 1
    assert delivery(service, id)['last_outcome'] == 'attempt_limit'
    assert service.conn.execute('SELECT outcome FROM attempts').fetchone()['outcome'] == 'lease_expired'
    overdue = accept(service, key='overdue')
    service.conn.execute('UPDATE deliveries SET deadline = created_at WHERE id = %s', (overdue,))
    assert claim_one(service.conn, settings) is None
    assert sweep(service.conn, settings) == 1
    row = delivery(service, overdue)
    assert (row['state'], row['claim_count'], row['last_outcome']) == ('dead', 0, 'deadline')


@pytest.mark.parametrize('status,expected', [(204, 'succeeded'), (400, 'dead'), (302, 'dead'), (503, 'ready')])
def test_settlement_paths(service, status, expected):
    id = accept(service)
    claim = claim_one(service.conn, service.settings)
    assert settle(service.conn, claim, http_outcome(status), service.settings, lambda *_: 1)
    row = delivery(service, id)
    assert row['state'] == expected and row['last_status'] == status
    attempt = service.conn.execute('SELECT * FROM attempts').fetchone()
    assert attempt['status'] == status and attempt['finished_at'] is not None
    if expected == 'ready':
        assert row['available_at'] > attempt['finished_at']
        assert claim_one(service.conn, service.settings) is None


@pytest.mark.parametrize('status,state', [(204, 'succeeded'), (400, 'dead')])
def test_terminal_delivery_stays_final(service, status, state):
    id = accept(service)
    receipt = send(service).json()
    claim = claim_one(service.conn, service.settings)
    assert settle(service.conn, claim, http_outcome(status), service.settings)
    final = delivery(service, id)
    assert final['state'] == state and final['terminal_at'] is not None
    assert sweep(service.conn, service.settings) == 0
    assert send(service).json() == receipt
    later = accept(service, key='later')
    assert not settle(service.conn, claim, http_outcome(503), service.settings)
    assert sweep(service.conn, service.settings) == 0
    assert str(claim_one(service.conn, service.settings).id) == later
    assert claim_one(service.conn, service.settings) is None
    assert delivery(service, id) == final
    event = service.client.get('/v1/events/' + receipt['event_id'], headers=headers(service)).json()
    destination, = event['deliveries']
    assert destination['state'] == state and destination['claim_count'] == 1
    assert destination['last_status'] == status and destination['last_outcome'] == f'http_{status}'


def test_deadline_does_not_revoke_a_live_lease(service):
    id = accept(service)
    claim = claim_one(service.conn, service.settings)
    service.conn.execute('UPDATE deliveries SET deadline = created_at WHERE id = %s', (id,))
    assert sweep(service.conn, service.settings) == 0
    assert settle(service.conn, claim, http_outcome(204), service.settings)
    assert delivery(service, id)['state'] == 'succeeded'


def test_claim_and_settlement_roll_back_atomically(service):
    id = accept(service)
    service.conn.execute('''
        CREATE FUNCTION fail_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected failure'; END; $$;
        CREATE TRIGGER fail_attempt BEFORE INSERT OR UPDATE ON attempts
        FOR EACH ROW EXECUTE FUNCTION fail_attempt();
    ''')
    try:
        with pytest.raises(psycopg.errors.RaiseException):
            claim_one(service.conn, service.settings)
        assert delivery(service, id)['generation'] == 0
        service.conn.execute('ALTER TABLE attempts DISABLE TRIGGER fail_attempt')
        claim = claim_one(service.conn, service.settings)
        service.conn.execute('ALTER TABLE attempts ENABLE TRIGGER fail_attempt')
        with pytest.raises(psycopg.errors.RaiseException):
            settle(service.conn, claim, http_outcome(204), service.settings)
        assert delivery(service, id)['state'] == 'leased'
        assert service.conn.execute('SELECT finished_at FROM attempts').fetchone()['finished_at'] is None
    finally:
        service.conn.execute('DROP TRIGGER fail_attempt ON attempts; DROP FUNCTION fail_attempt()')


def test_reaper_rechecks_expiry_and_is_bounded(service):
    id = accept(service)
    claim_one(service.conn, service.settings)
    expire(service, id)
    class RenewAfterDiscovery:
        def transaction(self):
            return service.conn.transaction()
        def execute(self, query, params=None):
            cursor = service.conn.execute(query, params)
            if 'SELECT id FROM deliveries' in query:
                service.conn.execute("UPDATE deliveries SET lease_until = clock_timestamp() + interval '1 minute'")
            return cursor
    assert sweep(RenewAfterDiscovery(), service.settings) == 0
    assert delivery(service, id)['state'] == 'leased'
    assert service.conn.execute('SELECT finished_at FROM attempts').fetchone()['finished_at'] is None
    accept(service, key='two')
    accept(service, key='three')
    service.conn.execute("UPDATE deliveries SET deadline = created_at WHERE state = 'ready'")
    assert sweep(service.conn, replace(service.settings, sweep_limit=1)) == 1
    assert sweep(service.conn, replace(service.settings, sweep_limit=1)) == 1
