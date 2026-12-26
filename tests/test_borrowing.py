"""Control every completion. Pending dict order is committed submission order."""
import json
from dataclasses import replace
from threading import Event
from uuid import UUID

import pytest

from app import queue_store
from app.dispatcher import Dispatcher, open_scheduler
from app.policy import http_outcome
from app.settings import Settings, load_settings
from tests.helpers import CandidateLog, Clock, HeldExecutor, create, delivery, expire, send


def test_soft_settings(monkeypatch):
    monkeypatch.setenv('TENANT_SOFT_CONCURRENCY', '2')
    with pytest.raises(ValueError, match='fair'):
        load_settings('unused')
    monkeypatch.setenv('SCHEDULING_POLICY', 'fair')
    assert load_settings('unused').endpoint_soft_concurrency is None
    monkeypatch.setenv('ENDPOINT_SOFT_CONCURRENCY', '1')
    settings = load_settings('unused')
    assert (settings.tenant_soft_concurrency, settings.endpoint_soft_concurrency) == (2, 1)
    monkeypatch.setenv('ENDPOINT_SOFT_CONCURRENCY', '1.5')
    with pytest.raises(ValueError):
        load_settings('unused')


@pytest.mark.parametrize('key,value', [
    ('tenant_soft_concurrency', 0), ('tenant_soft_concurrency', 5), ('tenant_soft_concurrency', True),
    ('endpoint_soft_concurrency', -1), ('endpoint_soft_concurrency', 3), ('endpoint_soft_concurrency', 1.5),
    ('workers', 1.5), ('tenant_concurrency', 2.5), ('endpoint_concurrency', 1.5)])
def test_invalid_concurrency(key, value):
    with pytest.raises(ValueError, match=key):
        Settings('', (), scheduling_policy='fair', **{key: value})


@pytest.fixture
def fair(service):
    # Sustained streams should be limited only by dispatch, not admission.
    service.conn.execute('UPDATE tenants SET token_burst=100, token_balance=100')
    return replace(service.settings, scheduling_policy='fair', workers=8,
                   tenant_concurrency=8, endpoint_concurrency=8,
                   tenant_soft_concurrency=2, endpoint_soft_concurrency=2,
                   circuit_breaker_enabled=True, circuit_breaker_failure_threshold=1)


@pytest.fixture
def held(fair):
    with open_scheduler(fair) as conn:
        yield Dispatcher(conn, fair, HeldExecutor(), None, Event(), lambda *_: 0, Clock())


def enqueue(service, kind, count, tenant='alpha'):
    assert create(service, kind, tenant, [kind]).status_code == 201
    payload = json.dumps({'type': kind}).encode()
    ids = []
    for n in range(count):
        response = send(service, f'{kind}-{n}', payload, tenant)
        assert response.status_code == 202
        item, = response.json()['deliveries']
        ids.append(UUID(item['delivery_id']))
    return ids


def pending(held):
    return [claim.id for claim in held.pending.values()]


def complete(held, delivery_id, status=204):
    future, = [f for f, claim in held.pending.items() if claim.id == delivery_id]
    future.set_result(http_outcome(status))


@pytest.mark.parametrize('policy,tenant,endpoint,soft_t,soft_e,expected', [
    ('fifo', 2, 2, None, None, 2), ('fifo', 2, 2, 2, 2, 2),
    ('fair', 2, 2, None, None, 2), ('fair', 2, 2, 2, 2, 2),
    ('fair', 8, 8, None, None, 8), ('fair', 8, 8, 2, 2, 8),
    ('fair', 4, 8, 2, 2, 4), ('fair', 8, 4, 2, 2, 4),
    ('fair', 8, 8, 2, None, 8), ('fair', 8, 8, None, 2, 8)])
def test_lone_endpoint(service, held, policy, tenant, endpoint, soft_t, soft_e, expected):
    held.settings = replace(held.settings, scheduling_policy=policy, tenant_concurrency=tenant,
                            endpoint_concurrency=endpoint, tenant_soft_concurrency=soft_t,
                            endpoint_soft_concurrency=soft_e)
    slow = enqueue(service, 'slow', 10)
    held.step()
    assert pending(held) == slow[:expected]
    complete(held, slow[0])
    held.step()
    assert pending(held) == slow[1:expected+1]


def test_empty_search_skips_duplicate_passes(held):
    held.conn = CandidateLog(held.conn)
    held.step()
    (sql, params, hits), = held.conn.queries
    assert params['tenants'] == held.roster and hits == 0
    assert 'd.tenant_id >' not in sql and 'd.tenant_id <=' not in sql
    assert held.last_tenant is None and held.turn == 0


@pytest.mark.parametrize('cold', [True, False])
@pytest.mark.parametrize('last_pass_hit', [False, True])
def test_every_distinct_pass_finishes_before_relaxing(service, held, cold, last_pass_hit):
    held.settings = replace(held.settings, workers=4, endpoint_soft_concurrency=1)
    enqueue(service, 'first', 1)
    enqueue(service, 'second', 2, 'beta')
    held.step()
    endpoints = {c.tenant_id: c.endpoint_id for c in held.pending.values()}
    alpha, beta = UUID(service.alpha), UUID(service.beta)
    assert len(held.pending) == 3
    if cold:
        # A fresh cursor sees the same three reservations via live_leases.
        held = Dispatcher(held.conn, held.settings, HeldExecutor(), None, Event())
    if last_pass_hit:
        # Only Beta's already borrowing endpoint has more work.
        response = send(service, 'extra', b'{"type":"second"}', 'beta')
        assert response.status_code == 202
        target = UUID(response.json()['deliveries'][0]['delivery_id'])
    held.conn = CandidateLog(held.conn)
    before = held.last_tenant, held.turn
    held.step()
    expected = [(alpha, [endpoints[alpha]]), (alpha, []), (beta, [endpoints[beta]]), (beta, [])]
    ranges = [''] if cold else ['>', '<=']
    observed = []
    for sql, params, _ in held.conn.queries:
        tenant, = params['tenants']
        assert params['last_tenant'] == before[0]
        boundary = next((op for op in ('>', '<=') if f'd.tenant_id {op}' in sql), '')
        observed.append((tenant, params['blocked'], boundary))
    assert observed == [(t, blocked, op) for t, blocked in expected for op in ranges]
    assert [hits for _, _, hits in held.conn.queries] == [0] * (len(observed) - 1) + [int(last_pass_hit)]
    if last_pass_hit:
        assert pending(held)[-1] == target
        assert (held.last_tenant, held.turn) == (beta, before[1] + 1)
    else:
        assert (held.last_tenant, held.turn) == before


@pytest.mark.parametrize('tenant', ['alpha', 'beta'])
def test_return_after_saturation_and_borrow_again(service, held, tenant):
    slow = enqueue(service, 'slow', 12)
    held.step()
    assert pending(held) == slow[:8]
    fast = enqueue(service, 'fast', 2, tenant)
    held.step()
    assert pending(held) == slow[:8]
    for i in (1, 2):
        complete(held, slow[i-1])
        held.step()
        assert pending(held) == slow[i:8] + fast[:i]
    for job in fast:
        complete(held, job)
    held.step()
    assert pending(held) == slow[2:10]


def test_tenant_priority_precedes_sibling_priority(service, held):
    held.settings = replace(held.settings, workers=4, endpoint_soft_concurrency=1)
    slow = enqueue(service, 'slow', 6)
    held.step()
    sibling = enqueue(service, 'healthy', 1)
    beta = enqueue(service, 'fast', 2, 'beta')
    for job in slow[:2]:
        complete(held, job)
    held.step()
    assert pending(held) == slow[2:4] + beta
    for job in beta:
        complete(held, job)
    held.step()
    assert pending(held) == slow[2:4] + sibling + [slow[4]]


def test_siblings_below_soft_return_to_oldest_first(service, held):
    slow = enqueue(service, 'slow', 10)
    held.step()
    healthy = enqueue(service, 'healthy', 2)
    for job in slow[:8]:
        complete(held, job)
    held.step()
    assert pending(held) == slow[8:] + healthy


def test_continuous_rotation_while_both_borrow(service, held):
    streams = {service.alpha: enqueue(service, 'slow', 12),
               service.beta: enqueue(service, 'fast', 12, 'beta')}
    order = [streams[tenant][i] for i in range(12) for tenant in sorted(streams)]
    held.step()
    for i in range(16):
        assert pending(held) == order[i:i+8]
        complete(held, order[i])
        held.step()
    assert pending(held) == order[16:]


def test_wrap_before_borrowing_then_overdue_sibling(service, held):
    held.settings = replace(held.settings, workers=2, tenant_soft_concurrency=1, endpoint_soft_concurrency=1)
    slow = enqueue(service, 'slow', 4)
    held.step()
    fast = enqueue(service, 'fast', 3, 'beta')
    sibling, = enqueue(service, 'healthy', 1)
    complete(held, slow[0])
    held.step()
    assert pending(held) == [slow[1], fast[0]]

    held.conn = CandidateLog(held.conn)
    complete(held, fast[0])
    held.step()
    assert pending(held) == [slow[1], fast[1]]
    assert [hits for _, _, hits in held.conn.queries] == [0, 1]

    # Two starts later Alpha is overdue. Its under-soft sibling beats the
    # older slow[2] without sending Alpha to the end of the ring.
    held.conn.queries.clear()
    complete(held, fast[1])
    held.step()
    assert pending(held) == [slow[1], sibling]
    assert 1 <= len(held.conn.queries) <= 2


@pytest.mark.parametrize('workers,soft', [(2, 1), (8, 2)])
@pytest.mark.parametrize('sibling', [True, False])
@pytest.mark.parametrize('slow_tenant,fast_tenant', [('alpha', 'beta'), ('beta', 'alpha')])
def test_fast_completions_cannot_bypass_a_tenant_forever(service, held, workers, soft, sibling,
                                                       slow_tenant, fast_tenant):
    held.settings = replace(held.settings, workers=workers, tenant_concurrency=workers,
                            endpoint_concurrency=workers, tenant_soft_concurrency=soft,
                            endpoint_soft_concurrency=soft)
    slow = enqueue(service, 'slow', workers if sibling else workers + 3, slow_tenant)
    held.step()
    fast = enqueue(service, 'fast', workers + 3, fast_tenant)
    complete(held, slow[0])
    held.step()
    assert pending(held) == slow[1:workers] + fast[:1]
    waiting = enqueue(service, 'healthy', 2, slow_tenant) if sibling else slow[workers:]

    # Only fast completes. When Beta is slow, both tenants are in the wrap
    # range. Beta's overdue turn must beat Alpha even on an at-soft endpoint.
    starts = [pending(held)[-1]]
    for _ in range(workers):
        complete(held, starts[-1])
        held.step()
        assert pending(held)[:-1] == slow[1:workers]
        starts.append(pending(held)[-1])
    assert starts == fast[:workers] + waiting[:1]
    assert starts[1:].index(waiting[0]) == workers - 1  # Gap since sibling arrival.

    complete(held, waiting[0])
    held.step()
    assert pending(held) == slow[1:workers] + [fast[workers]]
    for job in slow[1:workers]:
        complete(held, job)
    held.step()
    assert pending(held)[1] == waiting[1]  # First freed slow slot, no aging needed.


def test_borrowing_counts_inherited_and_expired_local_once(service, fair):
    settings = replace(fair, tenant_concurrency=4, endpoint_concurrency=4)
    slow = enqueue(service, 'slow', 8)
    with open_scheduler(settings) as previous:
        assert [queue_store.claim_one(previous, settings).id for _ in range(2)] == slow[:2]
    fast = enqueue(service, 'fast', 2, 'beta')
    with open_scheduler(settings) as conn:
        held = Dispatcher(conn, settings, HeldExecutor(), None, Event(), lambda *_: 0, Clock())
        held.step()
        assert pending(held) == fast + slow[2:4]
        expire(service, slow[2])
        held.step()
        assert delivery(service, slow[2])['state'] == 'ready'
        assert pending(held) == fast + slow[2:4]
        expire(service, slow[0])
        held.step()
        assert pending(held) == fast + slow[2:5]
        assert delivery(service, slow[2])['claim_count'] == 1


def test_spare_slots_cannot_reclaim_an_expired_running_id(service, held):
    slow = enqueue(service, 'slow', 2)
    held.step()
    expire(service, slow[0])
    held.step()
    assert delivery(service, slow[0])['state'] == 'ready'
    assert pending(held) == slow
    complete(held, slow[0])
    held.step()
    assert pending(held) == [slow[1], slow[0]]
    assert delivery(service, slow[0])['claim_count'] == 2


def test_borrowing_respects_cooldown_drain_and_one_probe(service, held):
    slow = enqueue(service, 'slow', 12)
    held.step()
    endpoint = next(iter(held.pending.values())).endpoint_id
    complete(held, slow[0], 503)
    held.step()
    circuit = held.circuit_breaker.circuits[endpoint]
    assert circuit.state == 'OPEN' and pending(held) == slow[1:8]
    fast = enqueue(service, 'fast', 8, 'beta')
    held.clock.now = circuit.cooldown_until
    for job in slow[1:7]:
        complete(held, job)
    held.step()
    assert pending(held) == [slow[7]] + fast[:7]
    complete(held, slow[7])
    complete(held, fast[0])
    held.step()
    assert circuit.state == 'HALF_OPEN' and pending(held) == fast[1:7] + [slow[8], fast[7]]
    complete(held, fast[1])
    held.step()
    assert pending(held) == fast[2:7] + [slow[8], fast[7]]
    complete(held, slow[8])
    held.step()
    assert circuit.state == 'CLOSED' and pending(held)[-2:] == slow[9:11]
