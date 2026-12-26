from dataclasses import replace
from datetime import timedelta
from threading import Event
from uuid import UUID

import pytest

from app import queue_store
from app.dispatcher import Dispatcher, open_scheduler
from app.policy import http_outcome
from tests.helpers import CandidateLog, HeldExecutor, accept, checked_backlog, create, delivery, send


def test_order_skip_wrap_and_retry_without_breaker(service, settings, policy):
    for tenant in ('alpha', 'beta'):
        for i in range(2):
            accept(service, key=str(i), tenant=tenant)
    roster = settings.tenants + ({'id': str(UUID(int=0))},)  # Also skip an idle tenant.
    settings = replace(settings, scheduling_policy=policy, workers=1, tenants=roster,
                       circuit_breaker_enabled=False, circuit_breaker_failure_threshold=1)
    with open_scheduler(settings) as conn:
        dispatcher = Dispatcher(conn, settings, HeldExecutor(), None, Event(), lambda *_: 0)
        assert dispatcher.circuit_breaker is None
        trace = []
        for _ in range(4):
            dispatcher.step()
            (future, claim), = dispatcher.pending.items()
            trace.append(str(claim.tenant_id))
            future.set_result(http_outcome(204))
        tenants = [service.alpha, service.beta]
        fifo = [service.alpha] * 2 + [service.beta] * 2
        assert trace == (sorted(tenants) * 2 if policy == 'fair' else fifo)
        cursor = dispatcher.last_tenant
        dispatcher.step()
        assert not dispatcher.pending and dispatcher.last_tenant == cursor
        only = accept(service, key='only-active')
        for number in (1, 2, 3):
            dispatcher.step()
            (future, claim), = dispatcher.pending.items()
            assert str(claim.id) == only and claim.claim_number == number
            future.set_result(http_outcome(503 if number < 3 else 204))
        dispatcher.step()
        assert not dispatcher.pending and delivery(service, only)['state'] == 'succeeded'


def rotation(roster, queues):
    """V4 oracle for stable queues with no hard exclusions."""
    start = 0
    while any(queues.values()):
        for tenant in roster[start:] + roster[:start]:
            if queues.get(tenant):
                yield queues[tenant].pop(0)
                start = roster.index(tenant) + 1
                break


@pytest.mark.parametrize('soft', [None, 1])
def test_equal_due_streams_match_rotation_across_gaps(service, settings, soft):
    low, high = sorted([UUID(service.alpha), UUID(service.beta)])
    gaps = tuple({'id': str(UUID(int=low.int + (high.int-low.int)*i//127))} for i in range(1, 127))
    settings = replace(settings, scheduling_policy='fair', tenants=settings.tenants + gaps,
                       workers=4, tenant_concurrency=4, endpoint_concurrency=4,
                       tenant_soft_concurrency=soft, endpoint_soft_concurrency=soft)
    queues = {}
    for tenant, n in [('alpha', 9), ('beta', 6)]:
        queues[UUID(getattr(service, tenant))] = sorted(
            UUID(accept(service, key=str(i), tenant=tenant)) for i in range(n))
    service.conn.execute('UPDATE deliveries SET available_at = statement_timestamp()')
    with open_scheduler(settings) as conn:
        held = Dispatcher(CandidateLog(conn), settings, HeldExecutor(), None, Event())
        expected = list(rotation(held.roster, queues))
        for i in range(len(expected)):
            held.step()
            assert [c.id for c in held.pending.values()] == expected[i:i+4]
            next(iter(held.pending)).set_result(http_outcome(204))
        held.step()
        assert not held.pending and held.turn == len(expected)
        assert checked_backlog(service.conn) == 0
        assert sum(hits for _, _, hits in held.conn.queries) == len(expected)


@pytest.mark.parametrize('first', ['alpha', 'beta'])
def test_activation_on_either_side_of_cursor(service, settings, first):
    other = 'beta' if first == 'alpha' else 'alpha'
    settings = replace(settings, scheduling_policy='fair', workers=1)
    with open_scheduler(settings) as conn:
        log = CandidateLog(conn)
        held = Dispatcher(log, settings, HeldExecutor(), None, Event())
        accept(service, tenant=first)
        held.step()
        cursor = UUID(getattr(service, first))
        assert held.last_tenant == cursor and len(log.queries) == 1
        next(iter(held.pending)).set_result(http_outcome(204))
        log.queries.clear()
        held.step()
        assert [hits for _, _, hits in log.queries] == [0, 0]
        assert held.last_tenant == cursor and held.turn == 1
        accept(service, tenant=first, key='again')
        target = accept(service, tenant=other)
        log.queries.clear()
        held.step()
        claim, = held.pending.values()
        assert str(claim.id) == target
        expected = [0, 1] if claim.tenant_id < cursor else [1]
        assert [hits for _, _, hits in log.queries] == expected


def test_roster_and_capped_oldest_filtered_before_limit(service, settings):
    outside = accept(service, tenant='beta')
    first = accept(service)
    older = accept(service, key='older')
    backup = create(service, 'backup').json()['endpoint_id']
    assert send(service, key='fanout').status_code == 202
    settings = replace(settings, scheduling_policy='fair', tenants=settings.tenants[:1],
                       workers=3, endpoint_concurrency=1)
    with open_scheduler(settings) as conn:
        held = Dispatcher(conn, settings, HeldExecutor(), None, Event())
        held.step()
        primary, sibling = held.pending.values()
        assert str(primary.id) == first and str(sibling.endpoint_id) == backup
        assert all(delivery(service, key)['claim_count'] == 0 for key in (outside, older))


def test_unswept_deadline_and_budget_do_not_hide_work(service, settings):
    retry = accept(service)
    with open_scheduler(settings) as conn:
        claim = queue_store.claim_one(conn, settings)
        assert queue_store.settle(conn, claim, http_outcome(503), settings, lambda *_: 0)
        expired = [accept(service, key=str(i)) for i in range(2)]
        service.conn.execute('UPDATE deliveries SET deadline = available_at WHERE claim_count = 0')
        target = accept(service, key='eligible')

        # A reduced claim budget on takeover also makes the old retry ineligible.
        settings = replace(settings, scheduling_policy='fair', workers=1, max_claims=1, sweep_limit=1)
        held = Dispatcher(CandidateLog(conn), settings, HeldExecutor(), None, Event())
        held.step()
        (future, selected), = held.pending.items()
        assert str(selected.id) == target and len(held.conn.queries) == 1
        assert sorted(delivery(service, key)['state'] for key in expired) == ['dead', 'ready']
        assert delivery(service, retry)['state'] == 'ready' and checked_backlog(service.conn) == 3
        future.set_result(http_outcome(204))
        held.step()
        held.step()
        assert delivery(service, retry)['last_outcome'] == 'attempt_limit'
        assert checked_backlog(service.conn) == 0


def test_delayed_retry_at_due_time_without_publication(service, settings, wall_clock):
    target = accept(service)
    now = delivery(service, target)['available_at']
    settings = replace(settings, scheduling_policy='fair', workers=1)
    with open_scheduler(settings) as conn:
        wall_clock(now, conn)
        held = Dispatcher(conn, settings, HeldExecutor(), None, Event(), lambda lo, hi: hi)
        held.step()
        next(iter(held.pending)).set_result(http_outcome(503))
        held.step()
        due = now + timedelta(seconds=settings.retry_base)
        assert not held.pending and delivery(service, target)['available_at'] == due
        assert checked_backlog(service.conn) == 1
        wall_clock(due, conn)
        held.step()
        retry, = held.pending.values()
        assert str(retry.id) == target and retry.claim_number == 2
        next(iter(held.pending)).set_result(http_outcome(204))
        held.step()
        assert checked_backlog(service.conn) == 0


def test_failed_recheck_waits_for_next_iteration(service, settings, wall_clock):
    first, second = sorted(['alpha', 'beta'], key=lambda name: getattr(service, name))
    accept(service, tenant=first)
    settings = replace(settings, scheduling_policy='fair', workers=1)
    with open_scheduler(settings) as conn:
        held = Dispatcher(conn, settings, HeldExecutor(), None, Event())
        held.step()
        next(iter(held.pending)).set_result(http_outcome(204))
        held.step()
        later = accept(service, tenant=second)
        fallback = accept(service, tenant=first, key='wrap')
        row = delivery(service, later)
        wall_clock(delivery(service, fallback)['available_at'], conn)

        class LoseEligibility(CandidateLog):
            def execute(self, sql, params=None):
                cursor = super().execute(sql, params)
                if 'SELECT d.id' in sql and cursor.rowcount and len(self.queries) == 1:
                    wall_clock(row['deadline'], conn)
                return cursor

        held.conn = LoseEligibility(conn)
        held.step()
        assert held.last_tenant == UUID(getattr(service, first)) and held.turn == 1
        assert not held.pending and delivery(service, later) == row
        assert [n for _, _, n in held.conn.queries] == [1]
        held.step()
        (future, claim), = held.pending.items()
        assert str(claim.id) == fallback and claim.claim_number == 1
        future.set_result(http_outcome(204))
        held.step()
        assert delivery(service, later)['state'] == 'dead' and checked_backlog(service.conn) == 0
