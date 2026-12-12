from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from queue import Queue
from threading import Event
from time import monotonic, sleep
from unittest.mock import Mock

import psycopg
import pytest

from app import queue_store
from app.circuit_breaker import Circuit
from app.dispatcher import Dispatcher, SchedulerError, open_scheduler
from app.policy import INCONCLUSIVE, TRANSIENT, Outcome, http_outcome
from tests.test_circuit_breaker import Clock
from tests.test_intake import counts, create, send
from tests.test_scheduling import HeldExecutor
from tests.test_queue import accept, delivery, expire


@pytest.fixture(params=['fifo', 'fair'])
def policy(request):
    return request.param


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
        # In particular, a saturated alpha tenant cannot hide later beta work.
        if workers > tenant_cap:
            assert len({c.tenant_id for c in claims}) == 2
        dispatcher.step()
        assert list(dispatcher.pending.values()) == claims
        assert service.conn.execute('SELECT count(*) AS n FROM attempts').fetchone()['n'] == len(claims)
    succeeded = service.conn.execute("SELECT id FROM deliveries WHERE state = 'succeeded'")
    assert {row['id'] for row in succeeded} == {claim.id for claim in claims}
    assert not service.conn.execute('SELECT 1 FROM attempts WHERE finished_at IS NULL').fetchone()


@pytest.mark.parametrize('breaker_enabled', [False, True])
def test_expired_running_future_charged_and_active_id_excluded(service, policy, breaker_enabled):
    id = accept(service)
    settings = replace(service.settings, scheduling_policy=policy, workers=3, tenant_concurrency=2,
                       endpoint_concurrency=1, circuit_breaker_enabled=breaker_enabled)
    with slow_dispatcher(settings) as (dispatcher, started):
        dispatcher.step()
        assert str(started.get(timeout=1)) == id
        expire(service, id)
        dispatcher.step()
        assert delivery(service, id)['state'] == 'ready'
        assert delivery(service, id)['claim_count'] == 1 and len(dispatcher.pending) == 1
        # Free global slots do not free the expired call's endpoint or tenant slot.
        accept(service, key='same-endpoint')
        create(service, 'backup')
        create(service, 'audit')
        send(service, key='other-endpoints')
        accept(service, tenant='beta')
        dispatcher.step()
        claims = list(dispatcher.pending.values())
        assert len(claims) == 3
        assert max(Counter(c.endpoint_id for c in claims).values()) == 1
        assert max(Counter(c.tenant_id for c in claims).values()) == 2
        assert delivery(service, id)['claim_count'] == 1
        # Deadline sweep still runs with every worker occupied.
        service.conn.execute("UPDATE deliveries SET deadline = clock_timestamp() WHERE state = 'ready'")
        dispatcher.step()
        assert service.conn.execute("SELECT count(*) AS n FROM deliveries WHERE state = 'ready'").fetchone()['n'] == 0


def test_active_id_excluded_even_when_caps_have_room(service, policy):
    id = accept(service)
    settings = replace(service.settings, scheduling_policy=policy, workers=3, tenant_concurrency=3, endpoint_concurrency=3)
    with slow_dispatcher(settings) as (dispatcher, started):
        dispatcher.step()
        assert str(started.get(timeout=1)) == id
        expire(service, id)
        dispatcher.step()
        assert len(dispatcher.pending) == 1 and delivery(service, id)['claim_count'] == 1
        assert delivery(service, id)['state'] == 'ready'
        later = accept(service, key='next')
        dispatcher.step()
        assert str(started.get(timeout=1)) == later and len(dispatcher.pending) == 2
    assert delivery(service, id)['state'] == 'ready' and delivery(service, later)['state'] == 'succeeded'


def test_second_dispatcher_refused_and_lock_lives_across_transactions(settings):
    with open_scheduler(settings) as first:
        with first.transaction():
            first.execute('SELECT 1')
        with pytest.raises(SchedulerError, match='Another dispatcher'):
            open_scheduler(settings)
    with open_scheduler(settings) as replacement:
        assert first.closed and not replacement.closed


@pytest.mark.parametrize('breaker_enabled', [False, True])
def test_live_inherited_lease_blocks_only_its_delivery(service, policy, breaker_enabled):
    inherited = accept(service)
    settings = replace(service.settings, scheduling_policy=policy, circuit_breaker_enabled=breaker_enabled,
                       workers=2, endpoint_concurrency=1)
    with open_scheduler(settings) as previous:
        queue_store.claim_one(previous, settings)
    before = delivery(service, inherited)
    later = [accept(service, key='two'), accept(service, tenant='beta')]
    with slow_dispatcher(settings) as (dispatcher, started):
        dispatcher.step()
        assert {str(started.get(timeout=1)) for _ in later} == set(later)
        assert delivery(service, inherited) == before
        expire(service, inherited)
        dispatcher.step()
        assert delivery(service, inherited)['state'] == 'ready'  # Full, still swept.
    with slow_dispatcher(settings) as (dispatcher, started):
        dispatcher.step()
        assert str(started.get(timeout=1)) == inherited
        assert delivery(service, inherited)['claim_count'] == 2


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


def test_uncertain_claim_commit_never_sends(service):
    id = accept(service)
    executor = Mock(spec=ThreadPoolExecutor)
    with open_scheduler(service.settings) as conn:
        dispatcher = Dispatcher(LoseCommitReply(conn), service.settings, executor, None, Event())
        with pytest.raises(psycopg.OperationalError):
            dispatcher.run()
        executor.submit.assert_not_called()
        assert not dispatcher.pending
    assert delivery(service, id)['state'] == 'leased'


@pytest.mark.parametrize('worker_fails', [False, True])
def test_session_loss_observes_running_worker_once_without_refill(service, caplog, worker_fails):
    id = accept(service)
    settings = replace(service.settings, workers=1, circuit_breaker_enabled=True)
    gate = Event()

    def slow(claim):
        assert gate.wait(5)
        if worker_fails:
            raise RuntimeError('private payload')
        return http_outcome(204)

    with open_scheduler(settings) as conn, ThreadPoolExecutor(max_workers=1) as executor:
        dispatcher = Dispatcher(conn, settings, executor, slow, Event())
        dispatcher.step()
        other = accept(service, key='two')
        future, = dispatcher.pending
        result = future.result

        def finish_during_drain():
            gate.set()
            return result(timeout=2)

        future.result = Mock(side_effect=finish_during_drain)
        service.conn.execute('SELECT pg_terminate_backend(%s, 1000)', (conn.info.backend_pid,))
        with pytest.raises(psycopg.OperationalError):
            dispatcher.run()
        future.result.assert_called_once_with()
        assert not dispatcher.pending and not dispatcher.circuit_breaker.circuits
    assert caplog.text.count('RuntimeError') == int(worker_fails) and 'private payload' not in caplog.text
    assert delivery(service, id)['state'] == 'leased' and delivery(service, other)['claim_count'] == 0


def test_shutdown_drains_success_and_finite_idle_wait(service):
    first = accept(service)
    other = accept(service, key='two')
    settings = replace(service.settings, workers=1)
    stop = Event()

    def send_and_stop(claim):
        stop.set()
        return http_outcome(204)

    with open_scheduler(settings) as conn, ThreadPoolExecutor(max_workers=1) as executor:
        dispatcher = Dispatcher(conn, settings, executor, send_and_stop, stop)
        dispatcher.run()
        assert not dispatcher.pending and delivery(service, first)['state'] == 'succeeded'
        assert delivery(service, other)['claim_count'] == 0
        service.conn.execute("UPDATE deliveries SET available_at = deadline WHERE state = 'ready'")
        stop.clear()
        with ThreadPoolExecutor(max_workers=1) as runner:
            future = runner.submit(dispatcher.run)
            sleep(0.05)
            started = monotonic()
            stop.set()
            future.result(timeout=1)
            assert monotonic() - started < 1


@pytest.fixture
def held(service, policy):
    settings = replace(service.settings, scheduling_policy=policy, workers=3, tenant_concurrency=3,
                       endpoint_concurrency=3, circuit_breaker_enabled=True,
                       circuit_breaker_failure_threshold=2, circuit_breaker_cooldown_seconds=30)
    with open_scheduler(settings) as conn:
        yield Dispatcher(conn, settings, HeldExecutor(), None, Event(), lambda *_: 0, Clock())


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


def test_disabled_circuit_preserves_immediate_retry_claims(service, policy):
    id = accept(service)
    settings = replace(service.settings, scheduling_policy=policy, circuit_breaker_enabled=False,
                       circuit_breaker_failure_threshold=1)
    with open_scheduler(settings) as conn:
        dispatcher = Dispatcher(conn, settings, HeldExecutor(), None, Event(), lambda *_: 0)
        assert dispatcher.circuit_breaker is None
        for number in (1, 2, 3):
            dispatcher.step()
            (future, claim), = dispatcher.pending.items()
            assert claim.claim_number == number and str(claim.id) == id
            future.set_result(http_outcome(503))
