from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from threading import Event
from time import monotonic, sleep

import psycopg
import pytest

from app import queue_store
from app.dispatcher import Dispatcher, open_scheduler
from app.policy import Outcome, http_outcome
from tests.test_circuit_breaker import Clock
from tests.test_intake import register, send
from tests.test_scheduling import HeldExecutor
from tests.test_queue import accept, delivery, expire


def drain(dispatcher, gate):
    gate.set()
    dispatcher.stop.set()
    dispatcher.run()


@pytest.mark.parametrize('workers,tenant_cap,endpoint_cap', [(3, 2, 1), (4, 1, 2), (4, 3, 1)])
@pytest.mark.parametrize('policy', ['fifo', 'fair'])
def test_slow_calls_bound_submissions_and_caps(service, policy, workers, tenant_cap, endpoint_cap):
    for tenant in ('alpha', 'beta'):
        for alias in ('primary', 'backup', 'audit'):
            register(service, alias, tenant)
        for n in range(3):
            assert send(service, key=str(n), tenant=tenant).status_code == 202
    settings = replace(service.settings, scheduling_policy=policy, workers=workers, tenant_concurrency=tenant_cap,
                       endpoint_concurrency=endpoint_cap)
    gate = Event()
    def slow(claim):
        assert gate.wait(5)
        return http_outcome(204)
    with open_scheduler(settings) as conn, ThreadPoolExecutor(max_workers=workers) as executor:
        dispatcher = Dispatcher(conn, settings, executor, slow, Event())
        try:
            dispatcher.step()
            claims = list(dispatcher.pending.values())
            session = service.conn.execute('SELECT state, xact_start FROM pg_stat_activity WHERE pid = %s',
                                           (conn.info.backend_pid,)).fetchone()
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
        finally:
            drain(dispatcher, gate)


@pytest.mark.parametrize('policy', ['fifo', 'fair'])
@pytest.mark.parametrize('breaker_enabled', [False, True])
def test_expired_running_future_charged_and_active_id_excluded(service, policy, breaker_enabled):
    id = accept(service)
    settings = replace(service.settings, scheduling_policy=policy, workers=3, tenant_concurrency=2,
                       endpoint_concurrency=1, circuit_breaker_enabled=breaker_enabled)
    gate = Event()
    def slow(claim):
        assert gate.wait(5)
        return http_outcome(204)
    with open_scheduler(settings) as conn, ThreadPoolExecutor(max_workers=3) as executor:
        dispatcher = Dispatcher(conn, settings, executor, slow, Event(), lambda *_: 0)
        try:
            dispatcher.step()
            expire(service, id)
            dispatcher.step()
            assert delivery(service, id)['state'] == 'ready'
            assert delivery(service, id)['generation'] == 1 and len(dispatcher.pending) == 1
            # Free global slots do not free the expired call's endpoint or tenant slot.
            accept(service, key='same-endpoint')
            register(service, 'backup')
            register(service, 'audit')
            send(service, key='other-endpoints')
            accept(service, tenant='beta')
            dispatcher.step()
            claims = list(dispatcher.pending.values())
            assert len(claims) == 3
            assert max(Counter(c.endpoint_id for c in claims).values()) == 1
            assert max(Counter(c.tenant_id for c in claims).values()) == 2
            assert delivery(service, id)['generation'] == 1
            # Deadline sweep still runs with every worker occupied.
            service.conn.execute("UPDATE deliveries SET deadline = created_at WHERE state = 'ready'")
            dispatcher.step()
            assert service.conn.execute("SELECT count(*) AS n FROM deliveries WHERE state = 'ready'").fetchone()['n'] == 0
        finally:
            drain(dispatcher, gate)


@pytest.mark.parametrize('policy', ['fifo', 'fair'])
def test_active_id_excluded_even_when_caps_have_room(service, policy):
    id = accept(service)
    settings = replace(service.settings, scheduling_policy=policy, workers=3, tenant_concurrency=3, endpoint_concurrency=3)
    gate = Event()
    def slow(claim):
        assert gate.wait(5)
        return http_outcome(204)
    with open_scheduler(settings) as conn, ThreadPoolExecutor(max_workers=3) as executor:
        dispatcher = Dispatcher(conn, settings, executor, slow, Event(), lambda *_: 0)
        try:
            dispatcher.step()
            expire(service, id)
            dispatcher.step()
            assert len(dispatcher.pending) == 1 and delivery(service, id)['generation'] == 1
            assert delivery(service, id)['state'] == 'ready'
        finally:
            drain(dispatcher, gate)


def test_second_dispatcher_refused_and_lock_lives_across_transactions(service, caplog):
    with open_scheduler(service.settings) as first:
        first_pid = first.info.backend_pid
        with first.transaction():
            first.execute('SELECT 1')
        with pytest.raises(RuntimeError, match='Another dispatcher'):
            open_scheduler(service.settings)
        assert 'Another dispatcher' in caplog.text
    with open_scheduler(service.settings) as next_instance:
        assert next_instance.info.backend_pid != first_pid


@pytest.mark.parametrize('breaker_enabled', [False, True])
def test_startup_waits_for_every_inherited_lease(service, breaker_enabled):
    inherited = accept(service)
    queue_store.claim_one(service.conn, service.settings)
    second = accept(service, key='two', tenant='beta')
    gate = Event()
    def slow(claim):
        assert gate.wait(5)
        return http_outcome(204)
    settings = replace(service.settings, circuit_breaker_enabled=breaker_enabled)
    with open_scheduler(settings) as conn, ThreadPoolExecutor(max_workers=4) as executor:
        dispatcher = Dispatcher(conn, settings, executor, slow, Event(), lambda *_: 0)
        try:
            dispatcher.step()
            assert dispatcher.starting and not dispatcher.pending
            assert delivery(service, second)['generation'] == 0
            expire(service, inherited)
            dispatcher.step()
            assert not dispatcher.starting and len(dispatcher.pending) == 2
            assert delivery(service, inherited)['generation'] == 2
        finally:
            drain(dispatcher, gate)


def test_submit_failure_stops_claims_drains_and_orphan_reconciles(service, caplog):
    accept(service)
    accept(service, tenant='beta')
    settings = replace(service.settings, max_claims=1)
    with open_scheduler(settings) as conn, ThreadPoolExecutor(max_workers=4) as executor:
        class FailSecondSubmit:
            calls = 0
            def submit(self, fn, claim):
                self.calls += 1
                if self.calls == 2:
                    raise RuntimeError('executor failed')
                return executor.submit(fn, claim)
        dispatcher = Dispatcher(conn, settings, FailSecondSubmit(), lambda _: http_outcome(204), Event())
        with pytest.raises(RuntimeError, match='Submission failed'):
            dispatcher.run()
        assert not dispatcher.pending and not dispatcher.accepting
        assert 'Submit failed' in caplog.text
        rows = service.conn.execute('SELECT * FROM deliveries ORDER BY created_at').fetchall()
        assert [r['state'] for r in rows] == ['succeeded', 'leased']
        expire(service, rows[1]['id'])
        assert queue_store.sweep(conn, settings) == 1
        assert delivery(service, rows[1]['id'])['last_outcome'] == 'attempt_limit'


def test_uncertain_claim_commit_never_sends(service):
    id = accept(service)
    sent = []
    with open_scheduler(service.settings) as conn, ThreadPoolExecutor(max_workers=1) as executor:
        class LoseCommitReply:
            def execute(self, *args):
                return conn.execute(*args)
            @contextmanager
            def transaction(self):
                with conn.transaction():
                    yield
                raise psycopg.OperationalError('injected lost COMMIT acknowledgement')
        dispatcher = Dispatcher(LoseCommitReply(), service.settings, executor, sent.append, Event())
        with pytest.raises(psycopg.OperationalError):
            dispatcher.run()
        assert sent == [] and dispatcher.pending == {}
    assert delivery(service, id)['state'] == 'leased'
    expire(service, id)
    assert queue_store.sweep(service.conn, service.settings, lambda *_: 0) == 1


def test_connection_loss_stops_claims_and_observes_running_work(service, caplog):
    id = accept(service)
    calls = []
    with open_scheduler(service.settings) as conn, ThreadPoolExecutor(max_workers=1) as executor:
        def fail(claim):
            calls.append(claim.id)
            raise RuntimeError('arbitrary secret must not be logged')
        dispatcher = Dispatcher(conn, service.settings, executor, fail, Event())
        dispatcher.step()
        service.conn.execute('SELECT pg_terminate_backend(%s)', (conn.info.backend_pid,))
        with pytest.raises(psycopg.OperationalError):
            dispatcher.run()
        assert len(calls) == 1 and not dispatcher.pending
    assert 'RuntimeError' in caplog.text and 'arbitrary secret' not in caplog.text
    assert delivery(service, id)['state'] == 'leased'


def test_shutdown_drains_success_and_finite_idle_wait(service):
    accept(service)
    stop = Event()
    def send_and_stop(claim):
        stop.set()
        return http_outcome(204)
    with open_scheduler(service.settings) as conn, ThreadPoolExecutor(max_workers=1) as executor:
        dispatcher = Dispatcher(conn, service.settings, executor, send_and_stop, stop)
        dispatcher.run()
        assert not dispatcher.pending
        assert service.conn.execute('SELECT state FROM deliveries').fetchone()['state'] == 'succeeded'
        stop.clear()
        idle = Dispatcher(conn, service.settings, executor, send_and_stop, stop)
        with ThreadPoolExecutor(max_workers=1) as runner:
            future = runner.submit(idle.run)
            sleep(0.05)
            started = monotonic()
            stop.set()
            future.result(timeout=1)
            assert monotonic() - started < 1


def test_unexpected_worker_failure_visible_and_recoverable(service, caplog):
    id = accept(service)
    def fail(claim):
        raise RuntimeError('private payload must not be logged')
    with open_scheduler(service.settings) as conn, ThreadPoolExecutor(max_workers=1) as executor:
        dispatcher = Dispatcher(conn, service.settings, executor, fail, Event())
        dispatcher.step()
        for future in dispatcher.pending:
            with pytest.raises(RuntimeError):
                future.result(timeout=1)
        dispatcher.step()
        assert not dispatcher.pending and delivery(service, id)['state'] == 'leased'
        assert 'RuntimeError' in caplog.text and 'private payload' not in caplog.text
        expire(service, id)
        assert queue_store.sweep(conn, service.settings, lambda *_: 0) == 1
        assert delivery(service, id)['state'] == 'ready'


def test_connection_loss_while_http_running_does_not_send_next_claim(service):
    id = accept(service)
    settings = replace(service.settings, workers=1)
    gate = Event()
    calls = []
    def slow(claim):
        calls.append(claim.id)
        assert gate.wait(5)
        return http_outcome(204)
    with open_scheduler(settings) as conn, ThreadPoolExecutor(max_workers=1) as executor:
        dispatcher = Dispatcher(conn, settings, executor, slow, Event())
        try:
            dispatcher.step()
            other = accept(service, key='two')
            service.conn.execute('SELECT pg_terminate_backend(%s)', (conn.info.backend_pid,))
            with ThreadPoolExecutor(max_workers=1) as runner:
                stopped = runner.submit(dispatcher.run)
                gate.set()
                with pytest.raises(psycopg.OperationalError):
                    stopped.result(timeout=2)
            assert len(calls) == 1 and dispatcher.pending == {}
            assert delivery(service, id)['state'] == 'leased'
            assert delivery(service, other)['generation'] == 0
        finally:
            gate.set()


def breaker_dispatcher(service, **overrides):
    settings = replace(service.settings, **{'circuit_breaker_enabled': True,
        'circuit_breaker_failure_threshold': 2, 'circuit_breaker_cooldown_seconds': 30,
        'workers': 3, 'tenant_concurrency': 3, 'endpoint_concurrency': 3, **overrides})
    clock = Clock()
    return Dispatcher(service.conn, settings, HeldExecutor(), None, Event(), lambda *_: 0, clock), clock


@pytest.mark.parametrize('policy', ['fifo', 'fair'])
def test_circuit_blocks_claims_but_healthy_endpoints_and_expiry_progress(service, policy):
    for i in range(3):
        accept(service, key=str(i))
    d, clock = breaker_dispatcher(service, scheduling_policy=policy)
    d.step()
    original = list(d.pending.items())
    endpoint = original[0][1].endpoint_id
    for future, _ in original[:2]:
        future.set_result(http_outcome(503))
    d.step()
    circuit = d.circuit_breaker.circuits[endpoint]
    assert circuit.state == 'OPEN' and len(d.pending) == 1
    register(service, 'backup')
    assert send(service, key='later').status_code == 202
    accept(service, tenant='beta')
    def snapshot():
        return service.conn.execute('SELECT * FROM deliveries WHERE endpoint_id = %s ORDER BY id',
                                    (endpoint,)).fetchall()
    before = snapshot()
    d.step()
    assert len(d.pending) == 3  # Old request still consumes a slot.
    assert snapshot() == before  # Includes available_at, lease, generation and claim budget.
    assert service.conn.execute('''SELECT count(*) AS n FROM attempts a JOIN deliveries d
        ON d.id = a.delivery_id WHERE d.endpoint_id = %s''', (endpoint,)).fetchone()['n'] == 3
    assert len({c.endpoint_id for c in d.pending.values()}) == 3
    for future, claim in d.pending.items():
        if claim.endpoint_id != endpoint:
            future.set_result(http_outcome(204))
    d.step()
    assert service.conn.execute("SELECT count(*) AS n FROM deliveries WHERE state = 'succeeded'").fetchone()['n'] == 2
    clock.now += 30
    d.step()
    assert len(d.pending) == 1 and circuit.state == 'OPEN'  # Draining is required even after cooldown.
    old_future, old_claim = original[2]
    expire(service, old_claim.id)
    d.step()
    assert len(d.pending) == 1 and delivery(service, old_claim.id)['state'] == 'ready'
    assert circuit.state == 'OPEN'  # Expired-but-running calls still block probing.
    service.conn.execute("UPDATE deliveries SET deadline = created_at WHERE state = 'ready'")
    d.step()
    assert all(r['state'] == 'dead' for r in snapshot()) and len(d.pending) == 1
    old_future.set_result(http_outcome(204))
    d.step()
    assert circuit.state == 'OPEN' and circuit.failures == 2 and not d.pending


@pytest.mark.parametrize('policy', ['fifo', 'fair'])
@pytest.mark.parametrize('probe_result', ['healthy', 'terminal', 'failure', 'neutral', 'stale', 'exception'])
def test_single_probe_and_settlement_fencing(service, policy, probe_result):
    for i in range(3):
        accept(service, key=str(i))
    d, clock = breaker_dispatcher(service, scheduling_policy=policy)
    d.step()
    original = list(d.pending.items())
    endpoint = original[0][1].endpoint_id
    for future, _ in original[:2]:
        future.set_result(http_outcome(503))
    d.step()
    original[2][0].set_result(http_outcome(204))  # Accepted late success must not close OPEN.
    d.step()
    circuit = d.circuit_breaker.circuits[endpoint]
    assert circuit.state == 'OPEN' and circuit.failures == 2
    clock.now += 30
    # No eligible row: cooldown alone cannot transition to HALF_OPEN.
    service.conn.execute("UPDATE deliveries SET available_at = clock_timestamp() + interval '1 hour' WHERE state = 'ready'")
    d.step()
    assert circuit.state == 'OPEN' and not d.pending
    service.conn.execute("UPDATE deliveries SET available_at = clock_timestamp() WHERE state = 'ready'")
    d.step()
    assert circuit.state == 'HALF_OPEN' and len(d.pending) == 1
    probe, claim = next(iter(d.pending.items()))
    attempts = service.conn.execute('SELECT count(*) AS n FROM attempts').fetchone()['n']
    d.step()
    assert len(d.pending) == 1
    assert service.conn.execute('SELECT count(*) AS n FROM attempts').fetchone()['n'] == attempts
    if probe_result == 'exception':
        probe.set_exception(RuntimeError('private error'))
    else:
        outcome = {'healthy': http_outcome(204), 'terminal': http_outcome(400), 'failure': http_outcome(503),
                   'neutral': Outcome('terminal', 'missing_secret'), 'stale': http_outcome(204)}[probe_result]
        if probe_result == 'stale':
            expire(service, claim.id)
        probe.set_result(outcome)
    d.step()
    if probe_result in ('healthy', 'terminal'):
        assert circuit.state == 'CLOSED' and circuit.failures == 0
        assert delivery(service, claim.id)['state'] == ('succeeded' if probe_result == 'healthy' else 'dead')
        assert len(d.pending) == 1  # Other ready delivery resumes immediately.
    else:
        assert circuit.state == 'OPEN' and circuit.cooldown_until == clock.now + 30 and not d.pending
        assert circuit.failures == (3 if probe_result == 'failure' else 2)
        if probe_result == 'exception':
            assert delivery(service, claim.id)['state'] == 'leased'
            expire(service, claim.id)
            d.step()
            assert delivery(service, claim.id)['state'] == 'ready'


@pytest.mark.parametrize('status', [204, 503])
def test_stale_closed_outcomes_do_not_reset_or_increment_health(service, status):
    accept(service)
    accept(service, key='two')
    d, _ = breaker_dispatcher(service)
    d.step()
    (first, _), (stale, claim) = list(d.pending.items())
    first.set_result(http_outcome(503))
    expire(service, claim.id)
    stale.set_result(http_outcome(status))
    d.accepting = False
    d.step()
    circuit = d.circuit_breaker.circuits[claim.endpoint_id]
    assert circuit.state == 'CLOSED' and circuit.failures == 1


def test_probe_submit_failure_keeps_open_and_orphan_lease(service):
    id = accept(service)
    d, clock = breaker_dispatcher(service, circuit_breaker_failure_threshold=1)
    d.step()
    future, claim = next(iter(d.pending.items()))
    future.set_result(http_outcome(503))
    d.step()
    clock.now += 30
    class FailedExecutor:
        def submit(self, *_):
            raise RuntimeError('submission failed')
    d.executor = FailedExecutor()
    with pytest.raises(RuntimeError, match='Submission failed'):
        d.run()
    assert d.circuit_breaker.circuits[claim.endpoint_id].state == 'OPEN'
    assert delivery(service, id)['state'] == 'leased' and not d.pending


def test_settlement_commit_error_is_fatal_before_health_update(service):
    id = accept(service)
    d, clock = breaker_dispatcher(service, circuit_breaker_failure_threshold=1)
    d.step()
    future, claim = next(iter(d.pending.items()))
    future.set_result(http_outcome(503))
    d.step()
    clock.now += 30
    d.step()
    next(iter(d.pending)).set_result(http_outcome(204))
    class LoseCommitReply:
        def execute(self, *args):
            return service.conn.execute(*args)
        @contextmanager
        def transaction(self):
            with service.conn.transaction():
                yield
            raise psycopg.OperationalError('injected lost COMMIT acknowledgement')
    d.conn = LoseCommitReply()
    with pytest.raises(psycopg.OperationalError):
        d.run()
    assert d.circuit_breaker.circuits[claim.endpoint_id].state == 'HALF_OPEN'
    assert delivery(service, id)['state'] == 'succeeded' and not d.pending
    # The fatal instance exits; restart discards uncertain health and uses existing lease recovery.
    restarted, _ = breaker_dispatcher(service)
    assert restarted.circuit_breaker.circuits == {}


def test_new_delivery_obeys_circuit_and_restart_resets_health(service):
    id = accept(service)
    d, _ = breaker_dispatcher(service, circuit_breaker_failure_threshold=1, max_claims=1)
    d.step()
    next(iter(d.pending)).set_result(http_outcome(503))
    d.step()
    dead = delivery(service, id)
    assert dead['state'] == 'dead'
    later = accept(service, key='later')
    before = delivery(service, later)
    assert before['state'] == 'ready' and before['endpoint_id'] == dead['endpoint_id']
    assert d.circuit_breaker.circuits[before['endpoint_id']].state == 'OPEN'
    d.step()
    assert delivery(service, later) == before and not d.pending
    restarted, _ = breaker_dispatcher(service, circuit_breaker_failure_threshold=1, max_claims=1)
    restarted.step()
    claim, = restarted.pending.values()
    assert str(claim.id) == later and claim.generation == 1
    assert delivery(service, id) == dead


@pytest.mark.parametrize('policy', ['fifo', 'fair'])
def test_disabled_circuit_preserves_immediate_retry_claims(service, policy):
    id = accept(service)
    d, _ = breaker_dispatcher(service, scheduling_policy=policy, circuit_breaker_enabled=False,
                              circuit_breaker_failure_threshold=1)
    for generation in (1, 2, 3):
        d.step()
        future, claim = next(iter(d.pending.items()))
        assert claim.generation == generation and str(claim.id) == id
        future.set_result(http_outcome(503))
    assert d.circuit_breaker is None
