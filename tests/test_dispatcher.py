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
from app.policy import http_outcome
from tests.test_intake import register, send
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
def test_expired_running_future_charged_and_active_id_excluded(service, policy):
    id = accept(service)
    settings = replace(service.settings, scheduling_policy=policy, workers=3, tenant_concurrency=2, endpoint_concurrency=1)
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


def test_startup_waits_for_every_inherited_lease(service):
    inherited = accept(service)
    queue_store.claim_one(service.conn, service.settings)
    second = accept(service, key='two', tenant='beta')
    gate = Event()
    def slow(claim):
        assert gate.wait(5)
        return http_outcome(204)
    with open_scheduler(service.settings) as conn, ThreadPoolExecutor(max_workers=4) as executor:
        dispatcher = Dispatcher(conn, service.settings, executor, slow, Event(), lambda *_: 0)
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
