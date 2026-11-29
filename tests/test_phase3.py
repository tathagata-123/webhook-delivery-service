from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier, Event
from uuid import UUID, uuid4

import psycopg
import pytest
from fastapi.testclient import TestClient

from app import queue_store
from app.api import create_app
from app.dispatcher import Dispatcher
from app.policy import http_outcome
from app.settings import load_settings
from tests.test_intake import RAW, bucket, headers, register, send
from tests.test_queue import accept, delivery, expire


def replay(service, id, run=1, tenant='alpha', client=None, **body):
    h = headers(service, tenant)
    h['X-Operator-Token'] = service.secrets['operator_token']
    return (client or service.client).post('/v1/deliveries/' + str(id) + '/replay', headers=h,
        json={'expected_run': run, 'reason': 'Phase 3 test', **body})


def dead(service, tenant='alpha'):
    id = accept(service, tenant=tenant)
    claim = queue_store.claim_one(service.conn, service.settings)
    assert queue_store.settle(service.conn, claim, http_outcome(400), service.settings)
    return id


class HeldExecutor:
    def submit(self, fn, claim):
        return Future()


@pytest.mark.parametrize('policy', ['fifo', 'fair'])
def test_deterministic_trace_and_idle_wrap(service, policy):
    ids = []
    for tenant in ('alpha', 'beta'):
        for i in range(2):
            ids.append(accept(service, key=str(i), tenant=tenant))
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


def test_replay_authorization_foreign_and_validation(service):
    id = dead(service)
    path = '/v1/deliveries/' + id + '/replay'
    body = {'expected_run': 1, 'reason': 'test'}
    assert service.client.post(path, json=body).status_code == 401
    assert service.client.post(path, headers=headers(service), json=body).status_code == 403
    assert service.client.post(path, headers={'Authorization': 'Bearer ' + service.secrets['operator_token']}, json=body).status_code == 401
    foreign = replay(service, id, tenant='beta')
    unknown = replay(service, uuid4(), tenant='beta')
    assert foreign.status_code == unknown.status_code == 404 and foreign.json() == unknown.json()
    for bad in ({'expected_run': True}, {'expected_run': 0}, {'reason': ''}, {'reason': 'x' * 257}, {'reason': '\x00'}, {'extra': 1}):
        assert replay(service, id, **bad).status_code == 422
    assert replay(service, id, run=2).status_code == 409
    service.conn.execute("UPDATE deliveries SET created_at = created_at - interval '8 days' WHERE id = %s", (id,))
    assert replay(service, id).status_code == 410


def test_duplicate_replay_after_terminal_and_exhausted_quotas(service):
    id = dead(service)
    before = delivery(service, id)
    service.conn.execute("UPDATE tenants SET last_refill = clock_timestamp() + interval '1 hour'")
    balance = bucket(service)['token_balance']
    barrier = Barrier(2)
    def command():
        barrier.wait()
        return replay(service, id)
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(command) for _ in range(2)]
        replies = [f.result() for f in futures]
    assert [r.status_code for r in replies] == [202, 202]
    assert replies[0].json() == replies[1].json()
    current = delivery(service, id)
    assert (current['run'], current['claim_count'], current['generation']) == (2, 0, 1)
    assert current['endpoint_id'] == before['endpoint_id'] and current['created_at'] == before['created_at']
    assert bucket(service)['token_balance'] == balance - 1
    claim = queue_store.claim_one(service.conn, service.settings)
    assert claim.generation == 2 and claim.claim_number == 1 and claim.raw_payload == RAW
    assert queue_store.settle(service.conn, claim, http_outcome(204), service.settings)
    service.conn.execute("UPDATE tenants SET token_balance = 0, backlog_cap = 1")
    assert replay(service, id, reason='different retry reason').json() == replies[0].json()
    assert delivery(service, id)['state'] == 'succeeded'
    detail = service.client.get('/v1/deliveries/' + id, headers=headers(service)).json()
    assert [a['outcome'] for a in detail['attempts']] == ['http_400', 'http_204']
    assert len(detail['replays']) == 1


@pytest.mark.parametrize('global_limit', [False, True])
def test_replay_races_intake_for_final_slot(service, global_limit):
    id = dead(service)
    register(service, tenant='beta')
    settings = replace(service.settings, global_cap=1 if global_limit else 2000)
    if not global_limit:
        service.conn.execute('UPDATE tenants SET backlog_cap = 1')
    barrier = Barrier(2)
    with TestClient(create_app(settings)) as client:
        def command():
            barrier.wait()
            return replay(service, id, client=client)
        def intake():
            barrier.wait()
            return client.post('/v1/events', headers=headers(service, 'beta' if global_limit else 'alpha', 'race'), content=RAW)
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(fn) for fn in (command, intake)]
            replies = [f.result() for f in futures]
    assert sorted(r.status_code for r in replies) == [202, 503 if global_limit else 429]
    assert service.conn.execute("SELECT count(*) AS n FROM deliveries WHERE state IN ('ready','leased')").fetchone()['n'] == 1


def test_replay_rate_rejection_refill_and_audit_rollback(service):
    id = dead(service)
    service.conn.execute("UPDATE tenants SET token_balance = 0, last_refill = clock_timestamp() + interval '1 hour'")
    assert replay(service, id).json()['detail']['reason'] == 'tenant_rate'
    assert delivery(service, id)['run'] == 1
    service.conn.execute("UPDATE tenants SET last_refill = clock_timestamp() - interval '1 second'")
    service.conn.execute('''
        CREATE FUNCTION fail_replay() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected audit failure'; END; $$;
        CREATE TRIGGER fail_replay BEFORE INSERT ON replays FOR EACH ROW EXECUTE FUNCTION fail_replay();
    ''')
    before = bucket(service)
    try:
        with pytest.raises(psycopg.errors.RaiseException):
            replay(service, id)
        assert delivery(service, id)['run'] == 1 and bucket(service) == before
    finally:
        service.conn.execute('DROP TRIGGER fail_replay ON replays; DROP FUNCTION fail_replay()')
    assert replay(service, id).status_code == 202


def test_replay_fences_expired_still_running_attempt(service):
    id = accept(service)
    settings = replace(service.settings, max_claims=1)
    old = queue_store.claim_one(service.conn, settings)
    expire(service, id)
    queue_store.sweep(service.conn, settings)
    assert replay(service, id).status_code == 202
    new = queue_store.claim_one(service.conn, settings)
    assert new.id == old.id and new.generation == old.generation + 1
    assert not queue_store.settle(service.conn, old, http_outcome(204), settings)
    assert queue_store.settle(service.conn, new, http_outcome(204), settings)


@pytest.mark.parametrize('variable,value', [('WORKERS', '0'), ('SCHEDULING_POLICY', 'random'),
    ('LEASE_SECONDS', 'nan'), ('GLOBAL_CAP', '-1'), ('REPLAY_MAX_AGE', '604801'), ('MAX_CLAIMS', '101')])
def test_invalid_runtime_settings(settings, monkeypatch, variable, value):
    monkeypatch.setenv(variable, value)
    with pytest.raises(ValueError):
        load_settings()
