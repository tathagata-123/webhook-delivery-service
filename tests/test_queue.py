from dataclasses import replace
from datetime import timedelta

import pytest

from app.metrics import summary
from app.policy import http_outcome
from app.queue_store import claim_one, settle, sweep
from tests.test_intake import create, headers, send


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


@pytest.fixture
def wall_clock(conn):
    # Resolve a controlled wall clock only on this disposable session, including at exact equality.
    conn.execute('''
        CREATE FUNCTION public.clock_timestamp() RETURNS timestamptz LANGUAGE sql AS $$
            SELECT COALESCE(current_setting('test.wall_clock', true)::timestamptz, pg_catalog.clock_timestamp())
        $$;
        SET search_path = public, pg_catalog;
    ''')
    try:
        yield lambda t: conn.execute("SELECT set_config('test.wall_clock', %s, false)", (t.isoformat(),))
    finally:
        conn.execute('RESET search_path; DROP FUNCTION public.clock_timestamp()')


def test_independent_live_claims_in_fifo_order(service, conn, settings):
    ids = sorted([accept(service), accept(service, key='two')])
    conn.execute('UPDATE deliveries SET available_at = statement_timestamp()')
    first, second = claim_one(conn, settings), claim_one(conn, settings)
    assert [str(first.id), str(second.id)] == ids
    assert first.claim_number == second.claim_number == 1
    assert claim_one(conn, settings) is None
    for claim in (second, first):
        assert settle(conn, claim, http_outcome(204), settings)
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
    new = claim_one(conn, settings)
    assert new.claim_number == 2 and new.deadline == old.deadline
    before = delivery(service, id)
    history = 'SELECT * FROM attempts ORDER BY claim_number'
    expired, current = conn.execute(history).fetchall()
    assert expired['outcome'] == 'lease_expired' and expired['finished_at'] == lease == expired['lease_until']
    assert current['finished_at'] is None and current['lease_until'] == before['lease_until']
    assert not settle(conn, old, http_outcome(204), settings)
    assert delivery(service, id) == before and conn.execute(history).fetchall() == [expired, current]
    assert settle(conn, new, http_outcome(204), settings)
    detail = service.client.get('/v1/deliveries/' + id, headers=headers(service)).json()
    assert (detail['state'], detail['claim_count'], detail['status']) == ('succeeded', 2, 204)
    assert service.client.get('/v1/deliveries/' + id, headers=headers(service, 'beta')).status_code == 404
    assert send(service).json()['deliveries'][0]['delivery_id'] == id
    metrics = summary(conn, settings)
    assert metrics['deliveries'] == 1
    assert metrics['completion_seconds'] - metrics['first_claim_seconds'] == settings.lease_seconds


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
    assert delivery(service, crash)['last_outcome'] == 'attempt_limit'
    assert conn.execute('SELECT outcome FROM attempts').fetchone()['outcome'] == 'lease_expired'
    exhausted = accept(service, key='retry')
    retry = claim_one(conn, settings)
    assert settle(conn, retry, http_outcome(503), settings, lambda *_: 0)
    overdue = accept(service, key='overdue')
    conn.execute('UPDATE deliveries SET deadline = available_at WHERE id = %s', (overdue,))
    assert claim_one(conn, limited) is None
    assert [sweep(conn, limited) for _ in range(3)] == [1, 1, 0]
    assert delivery(service, exhausted)['last_outcome'] == 'attempt_limit'
    row = delivery(service, overdue)
    assert (row['state'], row['claim_count'], row['last_outcome']) == ('dead', 0, 'deadline')
    attempts = conn.execute('SELECT outcome, finished_at FROM attempts').fetchall()
    assert len(attempts) == 2 and all(a['finished_at'] for a in attempts)
    assert {a['outcome'] for a in attempts} == {'http_503', 'lease_expired'}


@pytest.mark.parametrize('status,state', [(204, 'succeeded'), (400, 'dead'), (302, 'dead'), (503, 'ready')])
def test_settlement_and_terminal_finality(service, conn, settings, status, state):
    id = accept(service)
    receipt = send(service).json()
    claim = claim_one(conn, settings)
    assert settle(conn, claim, http_outcome(status), settings, lambda *_: 1)
    row = delivery(service, id)
    assert row['state'] == state and row['last_outcome'] == f'http_{status}'
    attempt, = conn.execute('SELECT * FROM attempts').fetchall()
    assert attempt['status'] == status and attempt['finished_at'] is not None
    event = service.client.get('/v1/events/' + receipt['event_id'], headers=headers(service)).json()
    destination, = event['deliveries']
    assert destination['state'] == state and destination['claim_count'] == 1
    assert destination['status'] == status and destination['last_outcome'] == row['last_outcome']
    if state == 'ready':
        assert row['available_at'] > attempt['finished_at']
        assert claim_one(conn, settings) is None
        return
    assert row['terminal_at'] is not None and sweep(conn, settings) == 0
    assert send(service).json() == receipt
    later = accept(service, key='later')
    assert not settle(conn, claim, http_outcome(503), settings)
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
