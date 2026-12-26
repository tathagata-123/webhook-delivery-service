"""Regression tests for contention, takeover, monotonic history and retry timing."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from threading import Event
from unittest.mock import Mock

import psycopg
import pytest

from app import queue_store
from app.dispatcher import Dispatcher, open_scheduler
from app.policy import http_outcome
from tests.helpers import HeldExecutor, accept, checked_backlog, delivery


def test_busy_alpha_does_not_lose_completed_beta(service, settings, conn):
    cfg = replace(settings, workers=2, max_claims=1, lease_seconds=0.7)
    alpha = accept(service)
    beta = accept(service, tenant='beta')
    with open_scheduler(cfg) as owner:
        d = Dispatcher(owner, cfg, HeldExecutor(), None, Event())
        d.step()
        first, second = d.pending
        first.set_result(http_outcome(204))
        second.set_result(http_outcome(204))
        first.result = Mock(wraps=first.result)
        with psycopg.connect(cfg.database_url) as holder:
            holder.execute('SELECT id FROM tenants WHERE id = %s FOR UPDATE', (service.alpha,))
            d.step()
            assert delivery(service, beta)['state'] == 'succeeded'
            assert delivery(service, alpha)['state'] == 'leased'
            assert list(d.pending) == list(d.deferred) == [first]
            assert checked_backlog(conn) == 1
        d.step()
        first.result.assert_called_once_with()
        assert not d.deferred and not d.pending
        assert delivery(service, alpha)['state'] == 'succeeded'
        assert checked_backlog(conn) == 0
        assert conn.execute('SELECT count(*) AS n FROM attempts WHERE status=204').fetchone()['n'] == 2


def test_expiry_rotates_past_locked_tenant(service, settings, conn):
    cfg = replace(settings, sweep_limit=1)
    alpha = accept(service)
    beta = accept(service, tenant='beta')
    conn.execute('UPDATE deliveries SET deadline = available_at')
    with open_scheduler(cfg) as owner:
        with psycopg.connect(cfg.database_url) as holder:
            holder.execute('SELECT id FROM tenants WHERE id = %s FOR UPDATE', (service.alpha,))
            assert queue_store.sweep(owner, cfg) == 0
            assert queue_store.sweep(owner, cfg) == 1
            assert delivery(service, beta)['state'] == 'dead'
            assert delivery(service, alpha)['state'] == 'ready'
            assert checked_backlog(conn) == 1
        assert queue_store.sweep(owner, cfg) == 1
        assert checked_backlog(conn) == 0


def test_fatal_statement_releases_owner_before_worker_drain(service, settings):
    accept(service)
    accept(service, tenant='beta')
    with ThreadPoolExecutor(1) as pool, open_scheduler(settings) as owner:
        d = Dispatcher(owner, settings, HeldExecutor(), None, Event())
        d.step()
        hanging, done = d.pending
        done.set_result(http_outcome(204))
        owner.execute('SET default_transaction_read_only=on')
        entered, original_result = Event(), hanging.result

        def drain():
            entered.set()
            return original_result(timeout=5)

        hanging.result = drain
        process = pool.submit(d.run)
        try:
            assert entered.wait(3) and not process.done()
            assert owner.closed
            with open_scheduler(settings) as standby:
                assert len(queue_store.live_leases(standby)) == 2
        finally:
            hanging.set_result(http_outcome(204))
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            process.result(timeout=3)
        assert not d.pending


@pytest.mark.parametrize('status', [204, 503])
def test_backwards_clock_does_not_break_history(service, settings, conn, wall_clock, status):
    target = accept(service)
    with open_scheduler(settings) as owner:
        claim = queue_store.claim_one(owner, settings)
        started = conn.execute('SELECT claimed_at FROM attempts').fetchone()['claimed_at']
        wall_clock(started - timedelta(seconds=1), owner)
        assert queue_store.settle(owner, claim, http_outcome(status), settings, lambda *_: 0)
        row = delivery(service, target)
        attempt = conn.execute('SELECT * FROM attempts').fetchone()
        assert attempt['finished_at'] == started and attempt['status'] == status
        if status == 204:
            assert row['state'] == 'succeeded' and row['terminal_at'] == started
            assert checked_backlog(conn) == 0
        else:
            assert row['state'] == 'ready' and row['available_at'] == started
            assert queue_store.claim_one(owner, settings) is None
            assert checked_backlog(conn) == 1


def test_deferred_completion_cannot_win_after_expiry(service, settings, conn, wall_clock):
    cfg = replace(settings, max_claims=1)
    target = accept(service)
    with open_scheduler(cfg) as owner:
        d = Dispatcher(owner, cfg, HeldExecutor(), None, Event())
        d.step()
        future, = d.pending
        future.set_result(http_outcome(204))
        with psycopg.connect(cfg.database_url) as holder:
            holder.execute('SELECT singleton FROM admission_guard FOR UPDATE')
            d.step()
            assert future in d.deferred
        wall_clock(delivery(service, target)['lease_until'], owner)
        d.step()
        assert not d.deferred and not d.pending
        assert delivery(service, target)['state'] == 'dead'
        assert conn.execute('SELECT outcome FROM attempts').fetchone()['outcome'] == 'lease_expired'
        assert checked_backlog(conn) == 0


def test_deferred_http_failure_keeps_its_first_jitter_decision(service, settings, conn, wall_clock):
    cfg = replace(settings, retry_base=10, retry_cap=10)
    target = accept(service)
    now = delivery(service, target)['deadline'] - timedelta(seconds=5)
    uniform = Mock(side_effect=[8, 0])  # Redrawing would make the delivery eligible again.
    with open_scheduler(cfg) as owner:
        wall_clock(now, owner)
        d = Dispatcher(owner, cfg, HeldExecutor(), None, Event(), uniform=uniform)
        d.step()
        future, = d.pending
        future.set_result(http_outcome(503))
        with psycopg.connect(cfg.database_url) as holder:
            holder.execute('SELECT singleton FROM admission_guard FOR UPDATE')
            d.step()
            assert future in d.deferred
        d.step()
        uniform.assert_called_once_with(0, 10)
        row = delivery(service, target)
        assert (row['state'], row['last_outcome']) == ('dead', 'retry_deadline')
        assert checked_backlog(conn) == 0
