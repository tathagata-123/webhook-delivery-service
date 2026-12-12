from concurrent.futures import Future
from dataclasses import replace
from threading import Event
from uuid import UUID

import pytest

from app.dispatcher import Dispatcher
from app.policy import http_outcome
from app.settings import load_settings
from tests.test_intake import register, send
from tests.test_queue import accept, delivery


class HeldExecutor:
    def submit(self, fn, claim):
        return Future()


@pytest.mark.parametrize('policy', ['fifo', 'fair'])
def test_deterministic_trace_and_idle_wrap(service, policy):
    for tenant in ('alpha', 'beta'):
        for i in range(2):
            accept(service, key=str(i), tenant=tenant)
    settings = replace(service.settings, scheduling_policy=policy, workers=1,
                       tenants=service.settings.tenants + ({'id': str(UUID(int=0))},))
    d = Dispatcher(service.conn, settings, HeldExecutor(), None, Event())
    trace = []
    for _ in range(4):
        d.step()
        future, claim = next(iter(d.pending.items()))
        trace.append(str(claim.tenant_id))
        future.set_result(http_outcome(204))
    d.step()
    expected = [service.alpha] * 2 + [service.beta] * 2
    if policy == 'fair':
        expected = sorted([service.alpha, service.beta]) * 2
    assert trace == expected
    assert not d.pending
    cursor = d.last_tenant
    for _ in range(3):
        d.step()
    assert d.last_tenant == cursor
    # Only alpha has work; beta and the unprovisioned-in-DB idle roster entry are skipped.
    one = accept(service, key='only-active')
    d.step()
    future, claim = next(iter(d.pending.items()))
    assert str(claim.id) == one
    future.set_result(http_outcome(503))
    d.uniform = lambda *_: 60
    d.step()
    assert not d.pending
    assert delivery(service, one)['state'] == 'ready'
    service.conn.execute('UPDATE deliveries SET available_at = clock_timestamp() WHERE id = %s', (one,))
    d.step()
    future, retry = next(iter(d.pending.items()))
    assert retry.id == claim.id and retry.generation == 2
    future.set_result(http_outcome(204))
    d.step()


@pytest.mark.parametrize('policy', ['fifo', 'fair'])
def test_capped_old_endpoint_does_not_hide_later_one(service, policy):
    first = accept(service)
    accept(service, key='old-capped')
    register(service, 'backup')
    send(service, key='later')
    settings = replace(service.settings, scheduling_policy=policy, workers=4,
                       tenant_concurrency=4, endpoint_concurrency=1)
    d = Dispatcher(service.conn, settings, HeldExecutor(), None, Event())
    d.step()
    claims = list(d.pending.values())
    assert len(claims) == 2 and str(claims[0].id) == first
    assert len({c.endpoint_id for c in claims}) == 2
    for f in d.pending:
        f.set_result(http_outcome(204))
    d.stop.set()
    d.step()


@pytest.mark.parametrize('variable,value', [('WORKERS', '0'), ('SCHEDULING_POLICY', 'random'),
    ('LEASE_SECONDS', 'nan'), ('GLOBAL_CAP', '-1'), ('MAX_CLAIMS', '101')])
def test_invalid_runtime_settings(settings, monkeypatch, variable, value):
    monkeypatch.setenv(variable, value)
    with pytest.raises(ValueError):
        load_settings()
