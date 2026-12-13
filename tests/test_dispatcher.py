import os
import subprocess
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from queue import Queue
from threading import Event
from unittest.mock import Mock

import psycopg
import pytest

from app import queue_store
from app.circuit_breaker import Circuit
from app.dispatcher import Dispatcher, SchedulerError, open_scheduler
from app.policy import INCONCLUSIVE, TRANSIENT, Outcome, http_outcome
from tests.helpers import Clock, HeldExecutor, accept, counts, create, delivery, expire, send


def test_sigterm_during_idle_poll(service):
    # Deliver SIGTERM inside Event.wait's non-reentrant condition, with a watchdog.
    child = """
import signal
from threading import Event
from types import SimpleNamespace
from app import dispatcher

idle = Event()
idle._cond.wait = lambda timeout: signal.raise_signal(signal.SIGTERM)
dispatcher.Event = lambda: idle
dispatcher.time = SimpleNamespace(sleep=idle.wait)
dispatcher.load_signing_keys = lambda: {}
dispatcher.main()
"""
    subprocess.run([sys.executable, '-c', child], check=True, timeout=5,
                   env=dict(os.environ, DATABASE_URL=service.settings.database_url))
    with open_scheduler(service.settings):
        pass  # The child released the advisory lock.


@contextmanager
def slow_dispatcher(settings):
    gate, started = Event(), Queue()

    def slow(claim):
        started.put(claim.id)
        assert gate.wait(5)
        return http_outcome(204)

    with open_scheduler(settings) as conn, ThreadPoolExecutor(max_workers=settings.workers) as executor:
        dispatcher = Dispatcher(conn, settings, executor, slow, Event(), lambda *_: 0)
        try:
            yield dispatcher, started
        finally:
            dispatcher.stop.set()
            gate.set()
            dispatcher.run()


@pytest.mark.parametrize('workers,tenant_cap,endpoint_cap', [(3, 2, 1), (4, 1, 2), (4, 3, 1)])
def test_slow_calls_bound_submissions_and_caps(service, policy, workers, tenant_cap, endpoint_cap):
    for tenant in ('alpha', 'beta'):
        for slug in ('primary', 'backup', 'audit'):
            create(service, slug, tenant)
        for n in range(3):
            assert send(service, key=str(n), tenant=tenant).status_code == 202
    settings = replace(service.settings, scheduling_policy=policy, workers=workers, tenant_concurrency=tenant_cap,
                       endpoint_concurrency=endpoint_cap)
    with slow_dispatcher(settings) as (dispatcher, started):
        dispatcher.step()
        claims = list(dispatcher.pending.values())
        assert {started.get(timeout=1) for _ in claims} == {c.id for c in claims}
        session = service.conn.execute('SELECT state, xact_start FROM pg_stat_activity WHERE pid = %s',
                                       (dispatcher.conn.info.backend_pid,)).fetchone()
        assert session['state'] == 'idle' and session['xact_start'] is None
        assert len(claims) == min(workers, 2 * tenant_cap)
        assert max(Counter(c.tenant_id for c in claims).values()) <= tenant_cap
        assert max(Counter(c.endpoint_id for c in claims).values()) <= endpoint_cap
        assert len({c.tenant_id for c in claims}) == 2
        dispatcher.step()
        assert list(dispatcher.pending.values()) == claims
    # Shutdown must drain exactly these workers, even with more due work.
    assert not dispatcher.pending and counts(service)['attempts'] == len(claims)
    succeeded = service.conn.execute("SELECT id FROM deliveries WHERE state = 'succeeded'")
    assert {row['id'] for row in succeeded} == {claim.id for claim in claims}
    assert not service.conn.execute('SELECT 1 FROM attempts WHERE finished_at IS NULL').fetchone()


def test_inherited_lease_and_exclusive_session_lock(service, settings, policy):
    inherited = accept(service)
    settings = replace(settings, scheduling_policy=policy, workers=2, endpoint_concurrency=1)
    with open_scheduler(settings) as previous:
        assert queue_store.claim_one(previous, settings)
        with pytest.raises(SchedulerError, match='Another dispatcher'):
            open_scheduler(settings)
    before = delivery(service, inherited)
    later = [accept(service, key='two'), accept(service, tenant='beta')]
    with slow_dispatcher(settings) as (dispatcher, started):
        dispatcher.step()
        assert {str(started.get(timeout=1)) for _ in later} == set(later)
        assert delivery(service, inherited) == before
        expire(service, inherited)
        dispatcher.step()
        assert delivery(service, inherited)['state'] == 'ready'  # Sweep despite a full pool.
    with slow_dispatcher(settings) as (dispatcher, started):
        dispatcher.step()
        assert str(started.get(timeout=1)) == inherited and delivery(service, inherited)['claim_count'] == 2


@pytest.fixture
def held(service, policy):
    settings = replace(service.settings, scheduling_policy=policy, workers=3, tenant_concurrency=3,
                       endpoint_concurrency=3, circuit_breaker_enabled=True,
                       circuit_breaker_failure_threshold=2)
    with open_scheduler(settings) as conn:
        yield Dispatcher(conn, settings, HeldExecutor(), None, Event(), lambda *_: 0, Clock())


@pytest.mark.parametrize('cap', [1, 3])
def test_expired_pending_blocks_active_id_and_counts_against_caps(service, held, cap):
    held.settings = replace(held.settings, tenant_concurrency=2, endpoint_concurrency=cap)
    first = accept(service)
    held.step()
    expire(service, first)
    held.step()
    assert len(held.pending) == 1 and delivery(service, first)['state'] == 'ready'
    same = accept(service, key='same-endpoint')
    backup = create(service, 'backup').json()['endpoint_id']
    send(service, key='later')
    beta = accept(service, tenant='beta')
    held.step()
    claims = list(held.pending.values())
    assert len(claims) == 3 and delivery(service, first)['claim_count'] == 1
    assert beta in {str(c.id) for c in claims}
    other, = [c for c in claims if str(c.id) not in (first, beta)]
    if cap == 1:
        assert str(other.endpoint_id) == backup  # Skip the older, capped endpoint.
    else:
        assert str(other.id) == same  # Spare slots allow another ID on the same endpoint.
    for future in held.pending:
        future.set_result(http_outcome(204))
    held.stop.set()
    held.run()
    assert delivery(service, first)['state'] == 'ready' and delivery(service, other.id)['state'] == 'succeeded'


class LoseCommitReply:
    def __init__(self, conn):
        self.conn = conn
        self.execute = conn.execute

    @contextmanager
    def transaction(self):
        with self.conn.transaction():
            yield
        self.execute = Mock(side_effect=AssertionError('SQL after uncertain commit'))
        raise psycopg.OperationalError('injected lost COMMIT acknowledgement')


def test_uncertain_claim_commit_never_sends(service, held):
    # Give the first tenant in the fair rotation something to claim.
    first = accept(service, tenant='alpha' if service.alpha < service.beta else 'beta')
    held.conn = LoseCommitReply(held.conn)
    held.executor.submit = Mock()
    with pytest.raises(psycopg.OperationalError):
        held.run()
    held.executor.submit.assert_not_called()
    assert not held.pending and delivery(service, first)['state'] == 'leased'


@pytest.mark.parametrize('worker_fails', [False, True])
def test_session_loss_drains_once_without_reconnect(service, held, caplog, worker_fails):
    first = accept(service)
    held.step()
    other = accept(service, key='two')
    future, = held.pending
    future.result = Mock(return_value=http_outcome(204), side_effect=RuntimeError('private') if worker_fails else None)
    service.conn.execute('SELECT pg_terminate_backend(%s, 1000)', (held.conn.info.backend_pid,))
    with pytest.raises(psycopg.OperationalError):
        held.run()
    future.result.assert_called_once_with()
    assert not held.pending and not held.circuit_breaker.circuits
    assert caplog.text.count('RuntimeError') == int(worker_fails) and 'private' not in caplog.text
    assert delivery(service, first)['state'] == 'leased' and delivery(service, other)['claim_count'] == 0


@pytest.fixture
def opened(service, held):
    for n in range(3):
        accept(service, key=str(n))
    held.step()
    first, second, old = held.pending
    endpoint = held.pending[old].endpoint_id
    first.set_result(http_outcome(503))
    second.set_result(http_outcome(503))
    held.step()
    circuit = held.circuit_breaker.circuits[endpoint]
    assert circuit == Circuit('OPEN', 2, 130) and list(held.pending) == [old]
    assert counts(service)['attempts'] == 3
    return circuit


@pytest.mark.parametrize('finish_during_sweep', [False, True])
def test_open_waits_for_expired_old_work_while_others_progress(service, held, opened, finish_during_sweep):
    (old, claim), = held.pending.items()
    create(service, 'backup')
    assert send(service, key='later').status_code == 202
    accept(service, tenant='beta')

    def snapshot():
        return service.conn.execute('SELECT * FROM deliveries WHERE endpoint_id = %s ORDER BY id',
                                    (claim.endpoint_id,)).fetchall()

    before = snapshot()
    held.step()
    assert snapshot() == before and len({c.endpoint_id for c in held.pending.values()}) == 3
    for future in held.pending:
        if future != old:
            future.set_result(http_outcome(204))
    held.clock.now = 130
    expire(service, claim.id)

    def retry_delay(*_):
        if finish_during_sweep:
            old.set_result(http_outcome(204))
        return 0

    held.uniform = retry_delay
    held.step()
    assert list(held.pending) == [old] and delivery(service, claim.id)['state'] == 'ready'
    assert opened == Circuit('OPEN', 2, 130) and counts(service)['attempts'] == 5
    assert service.conn.execute("SELECT count(*) AS n FROM deliveries WHERE state = 'succeeded'").fetchone()['n'] == 2
    service.conn.execute("UPDATE deliveries SET deadline = clock_timestamp() WHERE state = 'ready'")
    if not old.done():
        old.set_result(http_outcome(204))
    held.step()
    assert all(r['state'] == 'dead' for r in snapshot())
    assert opened == Circuit('OPEN', 2, 130) and not held.pending


@pytest.fixture
def drained(service, held, opened):
    (old, claim), = held.pending.items()
    held.clock.now = 129
    old.set_result(http_outcome(204))
    held.step()
    assert delivery(service, claim.id)['state'] == 'succeeded'
    assert opened == Circuit('OPEN', 2, 130) and not held.pending
    return opened


@pytest.mark.parametrize('result,state,failures', [
    (http_outcome(204), 'succeeded', 0), (http_outcome(400), 'dead', 0),
    (http_outcome(503), 'ready', 3), (Outcome(TRANSIENT, 'timeout'), 'ready', 3),
    (Outcome(INCONCLUSIVE, 'pool_timeout'), 'ready', 2), ('expired', 'ready', 2),
    ('exception', 'leased', 2)])
def test_single_probe_and_settlement_fencing(service, held, drained, result, state, failures, caplog):
    held.clock.now = 130
    service.conn.execute("UPDATE deliveries SET available_at = deadline WHERE state = 'ready'")
    held.step()
    assert drained.state == 'OPEN' and not held.pending and counts(service)['attempts'] == 3
    service.conn.execute("UPDATE deliveries SET available_at = clock_timestamp() WHERE state = 'ready'")
    held.step()
    (probe, claim), = held.pending.items()
    assert claim.claim_number == 2 and drained.state == 'HALF_OPEN'
    held.clock.now += 5
    if result == 'expired':
        expire(service, claim.id)
        result = http_outcome(204)
    held.step()
    assert list(held.pending) == [probe] and counts(service)['attempts'] == 4 and drained.state == 'HALF_OPEN'
    if result == 'exception':
        probe.set_exception(RuntimeError('private payload'))
    else:
        probe.set_result(result)
    held.step()
    assert delivery(service, claim.id)['state'] == state
    if failures:
        assert drained == Circuit('OPEN', failures, 165) and not held.pending
    else:
        assert drained == Circuit() and len(held.pending) == 1  # Refill immediately.
    if result == 'exception':
        assert caplog.text.count('RuntimeError') == 1 and 'private payload' not in caplog.text
        expire(service, claim.id)
        held.step()
        assert delivery(service, claim.id)['state'] == 'ready'


@pytest.mark.parametrize('status', [204, 503])
def test_stale_closed_outcomes_do_not_reset_or_increment_health(service, held, status):
    accept(service)
    accept(service, key='two')
    held.step()
    (first, _), (stale, claim) = held.pending.items()
    first.set_result(http_outcome(503))
    expire(service, claim.id)
    stale.set_result(http_outcome(status))
    held.stop.set()
    held.run()
    assert held.circuit_breaker.circuits[claim.endpoint_id] == Circuit('CLOSED', 1)


def test_failed_probe_submission_stops_claims_and_drains(service, held, drained):
    beta = accept(service, tenant='beta')
    held.step()
    previous, = held.pending
    held.clock.now = 130
    held.executor.submit = Mock(side_effect=RuntimeError('private failure'))
    held.step()
    held.executor.submit.assert_called_once()
    orphan = held.executor.submit.call_args.args[1]
    assert held.stop.is_set() and drained == Circuit('OPEN', 2, 130)
    previous.set_result(http_outcome(204))
    with pytest.raises(SchedulerError, match='Submission failed') as error:
        held.run()
    assert 'private' not in str(error.value) and not held.pending
    assert delivery(service, beta)['state'] == 'succeeded' and delivery(service, orphan.id)['state'] == 'leased'
    expire(service, orphan.id)
    assert queue_store.sweep(held.conn, held.settings) == 1
    assert delivery(service, orphan.id)['state'] == 'ready'


def test_uncertain_probe_commit_stops_before_health_or_other_writes(service, held, drained):
    held.clock.now = 130
    held.step()
    claim, = held.pending.values()
    beta = accept(service, tenant='beta')
    held.step()
    for future in held.pending:
        future.set_result(http_outcome(204))
        future.result = Mock(wraps=future.result)
    futures = list(held.pending)
    held.conn = LoseCommitReply(held.conn)
    with pytest.raises(psycopg.OperationalError):
        held.run()
    assert len(futures) == 2 and not held.pending and drained.state == 'HALF_OPEN'
    for future in futures:
        future.result.assert_called_once_with()
    assert delivery(service, claim.id)['state'] == 'succeeded' and delivery(service, beta)['state'] == 'leased'


def test_new_delivery_obeys_circuit_until_cold_restart(service, policy):
    id = accept(service)
    settings = replace(service.settings, scheduling_policy=policy, circuit_breaker_enabled=True,
                       circuit_breaker_failure_threshold=1, max_claims=1)
    with open_scheduler(settings) as conn:
        dispatcher = Dispatcher(conn, settings, HeldExecutor(), None, Event())
        dispatcher.step()
        next(iter(dispatcher.pending)).set_result(http_outcome(503))
        dispatcher.step()
        dead = delivery(service, id)
        assert dead['state'] == 'dead' and dead['last_outcome'] == 'attempt_limit'
        assert service.conn.execute('SELECT outcome FROM attempts').fetchone()['outcome'] == 'http_503'
        later = accept(service, key='later')
        before = delivery(service, later)
        assert dispatcher.circuit_breaker.circuits[before['endpoint_id']].state == 'OPEN'
        dispatcher.step()
        assert delivery(service, later) == before and not dispatcher.pending
    with slow_dispatcher(settings) as (restarted, started):
        assert not restarted.circuit_breaker.circuits and restarted.last_tenant is None
        restarted.step()
        assert str(started.get(timeout=1)) == later and delivery(service, later)['claim_count'] == 1
        assert delivery(service, id) == dead
