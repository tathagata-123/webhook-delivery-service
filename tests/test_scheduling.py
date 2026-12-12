from dataclasses import replace
from threading import Event
from uuid import UUID

from app.dispatcher import Dispatcher, open_scheduler
from app.policy import http_outcome
from tests.helpers import HeldExecutor, accept, delivery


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
