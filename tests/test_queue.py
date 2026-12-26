from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from unittest.mock import Mock

import psycopg
import pytest

from app.dispatcher import open_scheduler
from app.policy import http_outcome
from app.queue_store import claim_one, settle, sweep
from tests.helpers import accept, checked_backlog, delivery, expire, headers, send, wait_for_locks


def test_independent_live_claims_in_fifo_order(service, conn, settings):
    ids = sorted([accept(service), accept(service, key='two')])
    conn.execute('UPDATE deliveries SET available_at = statement_timestamp()')
    first, second = claim_one(conn, settings), claim_one(conn, settings)
    assert checked_backlog(conn) == 2
    assert [str(first.id), str(second.id)] == ids
    assert first.claim_number == second.claim_number == 1
    assert claim_one(conn, settings) is None
    for claim in (second, first):
        assert settle(conn, claim, http_outcome(204), settings)
    assert checked_backlog(conn) == 0
    assert not conn.execute('SELECT 1 FROM attempts WHERE finished_at IS NULL').fetchone()


def test_expiry_reclaim_and_stale_result(service, conn, settings, wall_clock):
    id = accept(service)
    old = claim_one(conn, settings)
    lease = delivery(service, id)['lease_until']
    wall_clock(lease)
    assert not settle(conn, old, http_outcome(204), settings)
    assert delivery(service, id)['state'] == 'leased'
    assert conn.execute('SELECT finished_at FROM attempts').fetchone()['finished_at'] is None
    assert sweep(conn, settings, lambda *_: 0) == 1
    assert checked_backlog(conn) == 1
    new = claim_one(conn, settings)
    assert new.claim_number == 2 and new.deadline == old.deadline
    before = delivery(service, id)
    history = 'SELECT * FROM attempts ORDER BY claim_number'
    expired, current = conn.execute(history).fetchall()
    assert expired['outcome'] == 'lease_expired' and expired['finished_at'] == lease == expired['lease_until']
    assert current['finished_at'] is None and current['lease_until'] == before['lease_until']
    assert not settle(conn, old, http_outcome(204), settings)
    assert delivery(service, id) == before and conn.execute(history).fetchall() == [expired, current]
    assert checked_backlog(conn) == 1
    assert settle(conn, new, http_outcome(204), settings)
    assert checked_backlog(conn) == 0
    detail = service.client.get('/v1/deliveries/' + id, headers=headers(service)).json()
    assert (detail['state'], detail['claim_count'], detail['status']) == ('succeeded', 2, 204)
    assert service.client.get('/v1/deliveries/' + id, headers=headers(service, 'beta')).status_code == 404
    assert send(service).json()['deliveries'][0]['delivery_id'] == id
    assert delivery(service, id)['terminal_at'] - expired['claimed_at'] == timedelta(seconds=settings.lease_seconds)


def test_live_success_after_deadline(service, conn, settings, wall_clock):
    id = accept(service)
    claim = claim_one(conn, replace(settings, lease_seconds=settings.delivery_lifetime + 10))
    wall_clock(delivery(service, id)['lease_until'] - timedelta(microseconds=1))
    assert sweep(conn, settings) == 0
    assert settle(conn, claim, http_outcome(204), settings)
    assert delivery(service, id)['terminal_at'] > claim.deadline


def test_recheck_time_at_each_write(service, conn, settings, wall_clock):
    id = accept(service)
    row = delivery(service, id)

    class ShiftAfterSelection:
        transaction = conn.transaction
        def execute(self, query, params=None):
            cursor = conn.execute(query, params)
            if 'ORDER BY' in query:
                wall_clock(shift_to)
            return cursor

    shift_to = row['deadline']
    assert claim_one(ShiftAfterSelection(), settings) is None
    assert delivery(service, id) == row and not conn.execute('SELECT 1 FROM attempts').fetchone()
    shift_to = row['available_at']
    assert sweep(ShiftAfterSelection(), settings) == 0
    assert checked_backlog(conn) == 1
    claim = claim_one(conn, settings)
    lease = delivery(service, id)['lease_until']

    def expire_during_decision(*_):
        wall_clock(lease)
        return 0

    assert not settle(conn, claim, http_outcome(503), settings, expire_during_decision)
    assert sweep(ShiftAfterSelection(), settings) == 0
    assert delivery(service, id)['state'] == 'leased'
    assert conn.execute('SELECT finished_at FROM attempts').fetchone()['finished_at'] is None


def test_presend_crash_and_bounded_ready_expiry(service, conn, settings):
    limited = replace(settings, max_claims=1, sweep_limit=1)
    crash = accept(service)
    claim_one(conn, limited)
    expire(service, crash)
    assert sweep(conn, limited) == 1
    assert checked_backlog(conn) == 0
    assert delivery(service, crash)['last_outcome'] == 'attempt_limit'
    assert conn.execute('SELECT outcome FROM attempts').fetchone()['outcome'] == 'lease_expired'
    exhausted = accept(service, key='retry')
    retry = claim_one(conn, settings)
    assert settle(conn, retry, http_outcome(503), settings, lambda *_: 0)
    overdue = accept(service, key='overdue')
    conn.execute('UPDATE deliveries SET deadline = available_at WHERE id = %s', (overdue,))
    assert claim_one(conn, limited) is None
    assert [sweep(conn, limited) for _ in range(3)] == [1, 1, 0]
    assert checked_backlog(conn) == 0
    assert delivery(service, exhausted)['last_outcome'] == 'attempt_limit'
    row = delivery(service, overdue)
    assert (row['state'], row['claim_count'], row['last_outcome']) == ('dead', 0, 'deadline')
    attempts = conn.execute('SELECT outcome, finished_at FROM attempts').fetchall()
    assert len(attempts) == 2 and all(a['finished_at'] for a in attempts)
    assert {a['outcome'] for a in attempts} == {'http_503', 'lease_expired'}


@pytest.mark.parametrize('status,state', [(204, 'succeeded'), (400, 'dead'), (503, 'ready')])
def test_settlement_and_terminal_finality(service, conn, settings, wall_clock, status, state):
    id = accept(service)
    receipt = send(service).json()
    claim = claim_one(conn, settings)
    assert settle(conn, claim, http_outcome(status), settings, lambda *_: 1)
    assert checked_backlog(conn) == (1 if state == 'ready' else 0)
    row = delivery(service, id)
    assert row['state'] == state and row['last_outcome'] == f'http_{status}'
    attempt, = conn.execute('SELECT * FROM attempts').fetchall()
    assert attempt['status'] == status and attempt['finished_at'] is not None
    def check_status(expected_state, number, code):
        event = service.client.get('/v1/events/' + receipt['event_id'], headers=headers(service)).json()
        target, = event['deliveries']
        detail = service.client.get('/v1/deliveries/' + id, headers=headers(service)).json()
        for view in (target, detail):
            assert (view['state'], view['claim_count'], view['status']) == (expected_state, number, code)
            assert view['last_outcome'] == row['last_outcome']

    check_status(state, 1, status)
    if state == 'ready':
        assert row['available_at'] > attempt['finished_at']
        wall_clock(attempt['finished_at'])
        assert claim_one(conn, settings) is None
        wall_clock(row['available_at'])
        assert claim_one(conn, settings).claim_number == 2
        check_status('leased', 2, None)
        return
    assert row['terminal_at'] is not None and sweep(conn, settings) == 0
    assert send(service).json() == receipt
    later = accept(service, key='later')
    assert not settle(conn, claim, http_outcome(503), settings)
    assert checked_backlog(conn) == 1
    assert sweep(conn, settings) == 0 and str(claim_one(conn, settings).id) == later
    assert claim_one(conn, settings) is None and delivery(service, id) == row


def test_attempt_insert_failure_rolls_back_claim(service, conn, settings):
    id = accept(service)
    before = delivery(service, id)
    conn.execute('''
        CREATE FUNCTION skip_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RETURN NULL; END; $$;
        CREATE TRIGGER skip_attempt BEFORE INSERT ON attempts FOR EACH ROW EXECUTE FUNCTION skip_attempt();
    ''')
    try:
        with pytest.raises(RuntimeError, match='create an attempt'):
            claim_one(conn, settings)
        assert delivery(service, id) == before and not conn.execute('SELECT 1 FROM attempts').fetchone()
    finally:
        conn.execute('DROP TRIGGER skip_attempt ON attempts; DROP FUNCTION skip_attempt()')


@pytest.mark.parametrize('expired', [False, True])
@pytest.mark.parametrize('damage', ['DELETE FROM attempts', 'UPDATE attempts SET finished_at = clock_timestamp()'])
def test_missing_open_attempt_rolls_back_delivery(service, conn, settings, expired, damage):
    id = accept(service)
    claim = claim_one(conn, settings)
    if expired:
        expire(service, id)
    conn.execute(damage)
    before = delivery(service, id)
    history = conn.execute('SELECT * FROM attempts').fetchall()
    with pytest.raises(RuntimeError, match='no open attempt'):
        if expired:
            sweep(conn, settings)
        else:
            settle(conn, claim, http_outcome(204), settings)
    assert delivery(service, id) == before and conn.execute('SELECT * FROM attempts').fetchall() == history
    assert checked_backlog(conn) == 1


@pytest.fixture(params=['finish', 'expired_lease', 'expired_ready'])
def terminal(request, service, conn, settings):
    limited = replace(settings, max_claims=1)
    target = accept(service)
    if request.param == 'expired_ready':
        conn.execute('UPDATE deliveries SET deadline = available_at')
    else:
        claim = claim_one(conn, limited)
        if request.param == 'finish':
            return target, lambda scheduler: settle(scheduler, claim, http_outcome(204), limited)
        expire(service, target)
    return target, lambda scheduler: sweep(scheduler, limited)


def run_with_counter_timeout(service, scheduler, target, change, counter, *, defer=False):
    conn = service.conn
    before = delivery(service, target)
    if defer:
        attempt, = conn.execute('SELECT * FROM attempts').fetchall()
        assert before['state'] == 'leased' and attempt['finished_at'] is None
    with ThreadPoolExecutor(1) as threads:
        with psycopg.connect(service.settings.database_url) as publisher:
            if counter == 'tenant':
                publisher.execute('SELECT id FROM tenants WHERE id = %s FOR UPDATE', (service.alpha,))
            else:
                publisher.execute('SELECT singleton FROM admission_guard FOR UPDATE')
            pending = threads.submit(change, scheduler)
            first, = wait_for_locks(conn, 1)
            assert first['xid'] and publisher.info.backend_pid in first['blockers']
            # Observe the retry in a new transaction on the same leader after the short scheduler lock timeout.
            second, = wait_for_locks(conn, 1, after_xid=first['xid'])
            assert first['pid'] == second['pid'] == scheduler.info.backend_pid
            assert publisher.info.backend_pid in second['blockers']
            assert delivery(service, target) == before and checked_backlog(conn) == 1
            if defer:
                # Keep the publisher in its transaction until both writes have rolled back.
                assert pending.result(timeout=3) == 0
                assert scheduler.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
                assert delivery(service, target) == before and checked_backlog(conn) == 1
                assert conn.execute('SELECT * FROM attempts').fetchall() == [attempt]
                return
        assert pending.result(timeout=3)
        assert scheduler.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
        assert checked_backlog(conn) == 0
        assert conn.execute('SELECT 1 FROM attempts WHERE finished_at IS NULL').fetchone() is None


@pytest.mark.parametrize('counter', ['tenant', 'global'])
def test_counter_lock_timeout_retries_rolled_back_transaction(service, terminal, conn, settings, counter):
    target, change = terminal
    with open_scheduler(settings) as scheduler:
        run_with_counter_timeout(service, scheduler, target, change, counter)
        assert not change(scheduler) and checked_backlog(conn) == 0


def test_ready_expiry_can_finish_on_a_later_sweep(service, conn, settings):
    target = accept(service)
    conn.execute('UPDATE deliveries SET deadline = available_at')
    before = delivery(service, target)
    with open_scheduler(settings) as scheduler:
        with conn.transaction():
            conn.execute('SELECT singleton FROM admission_guard FOR UPDATE')
            assert sweep(scheduler, settings) == 0
            assert scheduler.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
            assert delivery(service, target) == before and checked_backlog(conn) == 1
        assert claim_one(scheduler, settings) is None
        assert sweep(scheduler, settings) == 1
        assert delivery(service, target)['state'] == 'dead'
        assert checked_backlog(conn) == 0 and not conn.execute('SELECT 1 FROM attempts').fetchone()


@pytest.mark.parametrize('expired,counter,defer', [
    pytest.param(False, 'global', False, id='live_503'),
    pytest.param(True, 'global', False, id='expired_lease'),
    pytest.param(True, 'tenant', True, id='deferred_tenant'),
    pytest.param(True, 'global', True, id='deferred_global'),
])
def test_counter_retry_preserves_jitter_decision(service, conn, settings, wall_clock, expired, counter, defer):
    settings = replace(settings, max_claims=2, retry_base=10, retry_cap=10)
    target = accept(service)
    now = delivery(service, target)['deadline'] - timedelta(seconds=5)
    # Eight seconds misses the deadline. A second draw would allow an immediate retry.
    uniform = Mock(side_effect=[8, 0])
    with open_scheduler(settings) as scheduler:
        claim_at = now - timedelta(seconds=settings.lease_seconds) if expired else now
        wall_clock(claim_at, scheduler)
        claim = claim_one(scheduler, settings)
        assert claim.claim_number == 1
        if expired:
            wall_clock(now, scheduler)

        def change(session):
            if expired:
                return sweep(session, settings, uniform)
            return settle(session, claim, http_outcome(503), settings, uniform)

        run_with_counter_timeout(service, scheduler, target, change, counter, defer=defer)
        if defer:
            uniform.assert_called_once_with(0, 10)
            now += timedelta(seconds=1)
            wall_clock(now, scheduler)
            assert sweep(scheduler, settings, uniform) == 1
        uniform.assert_called_once_with(0, 10)
        assert checked_backlog(conn) == 0
        row = delivery(service, target)
        assert (row['state'], row['last_outcome'], row['terminal_at']) == ('dead', 'retry_deadline', now)
        attempt, = conn.execute('SELECT * FROM attempts').fetchall()
        assert (attempt['delivery_id'], attempt['claim_number'], attempt['finished_at']) == (claim.id, 1, now)
        expected = ('lease_expired', None) if expired else ('http_503', 503)
        assert (attempt['outcome'], attempt['status']) == expected
        assert claim_one(scheduler, settings) is None


def test_terminal_release_failure_rolls_back_attempt_and_counters(service, terminal, conn):
    target, change = terminal
    before = delivery(service, target)
    history = conn.execute('SELECT * FROM attempts').fetchall()
    # A failure writing the last counter rolls back the tenant decrement too.
    conn.execute('ALTER TABLE admission_guard ADD CONSTRAINT fail_release CHECK (outstanding > 0)')
    try:
        with pytest.raises(psycopg.errors.CheckViolation, match='fail_release'):
            change(conn)
        assert delivery(service, target) == before
        assert conn.execute('SELECT * FROM attempts').fetchall() == history
        assert checked_backlog(conn) == 1
    finally:
        conn.execute('ALTER TABLE admission_guard DROP CONSTRAINT fail_release')
    assert change(conn) and checked_backlog(conn) == 0


@pytest.mark.parametrize('damage', ['UPDATE tenants SET outstanding = 0',
                                    'UPDATE admission_guard SET outstanding = 0',
                                    'DELETE FROM admission_guard'])
def test_missing_or_empty_counter_cannot_close_attempt(service, conn, settings, damage):
    target = accept(service)
    claim = claim_one(conn, settings)
    before = delivery(service, target)
    with conn.transaction(force_rollback=True):
        conn.execute(damage)
        totals = conn.execute('SELECT name, outstanding FROM tenants ORDER BY name').fetchall()
        with pytest.raises(RuntimeError, match='counter'):
            settle(conn, claim, http_outcome(204), settings)
        assert delivery(service, target) == before
        assert conn.execute('SELECT finished_at FROM attempts').fetchone()['finished_at'] is None
        assert conn.execute('SELECT name, outstanding FROM tenants ORDER BY name').fetchall() == totals
    assert checked_backlog(conn) == 1


def test_lease_expires_during_counter_wait(service, conn, settings, wall_clock):
    target = accept(service)
    claim = claim_one(conn, settings)
    lease = delivery(service, target)['lease_until']
    wall_clock(lease - timedelta(microseconds=1))
    conn.execute("SET lock_timeout = '50ms'")
    with psycopg.connect(settings.database_url) as holder:
        holder.execute('SELECT singleton FROM admission_guard FOR UPDATE')
        # The first write is live. Move the clock at the start of the second transaction.
        class AdvanceClock:
            execute = conn.execute
            calls = 0

            def transaction(self):
                self.calls += 1
                if self.calls == 2:
                    wall_clock(lease)
                return conn.transaction()

        scheduler = AdvanceClock()
        assert not settle(scheduler, claim, http_outcome(204), settings)
        assert scheduler.calls == 2
        assert delivery(service, target)['state'] == 'leased' and checked_backlog(conn) == 1
        assert conn.execute('SELECT finished_at FROM attempts').fetchone()['finished_at'] is None
    assert sweep(conn, replace(settings, max_claims=1)) == 1
    assert checked_backlog(conn) == 0
