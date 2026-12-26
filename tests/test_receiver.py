import socket
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier, Event, Thread
from time import monotonic, sleep, time
from unittest.mock import patch
from uuid import uuid4

import httpx
import psycopg
import pytest
import uvicorn
from fastapi.testclient import TestClient
from psycopg.rows import dict_row

from app.circuit_breaker import Circuit
from app.dispatcher import Dispatcher, SchedulerError, open_scheduler
from app.queue_store import claim_one, settle, sweep
from app.signing import signed_headers
from app.worker import make_client, send_once
from receiver.app import create_app
from scripts.isolated import configure_fault
from tests.helpers import RAW, Fixture, accept, create, delivery


@pytest.fixture
def receiver(databases, service, monkeypatch):
    keys = {service.alpha: 'alpha-test-signing', service.beta: 'beta-test-signing'}
    endpoint = create(service).json()['endpoint_id']
    path = f'/hooks/{service.alpha}/primary'
    app = create_app(keys, databases.receiver_runtime, faults_enabled=True)
    sock = socket.socket()
    sock.bind(('127.0.0.1', 0))
    address = sock.getsockname()
    getaddrinfo = socket.getaddrinfo

    def resolve(host, port, *args, **kwargs):
        if (host, port) == ('receiver', 9000):
            host, port = address
        return getaddrinfo(host, port, *args, **kwargs)

    monkeypatch.setattr(socket, 'getaddrinfo', resolve)
    server = uvicorn.Server(uvicorn.Config(app, log_level='error', access_log=False))
    thread = Thread(target=server.run, kwargs={'sockets': [sock]})
    with psycopg.connect(databases.receiver, autocommit=True, row_factory=dict_row) as conn:
        conn.execute('TRUNCATE inbox, business, arrivals, faults')
        thread.start()
        try:
            with httpx.Client(base_url='http://receiver:9000', trust_env=False, timeout=3) as client:
                end = monotonic() + 5
                while not server.started and monotonic() < end:
                    sleep(0.01)
                assert server.started and client.get('/healthz').status_code == 200
                yield Fixture(client=client, conn=conn, endpoint=endpoint, path=path, keys=keys,
                              secret=keys[service.alpha].encode(), url=databases.receiver_runtime, pool=app.state.pool)
        finally:
            server.should_exit = True
            thread.join(5)
            assert not thread.is_alive()
            sock.close()


def signed(receiver, delivery=None):
    headers = signed_headers(receiver.secret, int(time()), receiver.path,
                             receiver.endpoint, delivery or uuid4(), RAW)
    return receiver.client.post(receiver.path, content=RAW, headers=headers)


def observed(receiver):
    return receiver.conn.execute('''SELECT
        (SELECT count(*) FROM inbox) AS inbox,
        (SELECT COALESCE(sum(effects), 0) FROM business) AS effects,
        (SELECT COALESCE(sum(requests), 0) FROM arrivals) AS arrivals''').fetchone()


def test_rejected_probe_cannot_send_after_enqueue(service, receiver):
    first = accept(service, tenant='beta')
    release = Event()

    def send(claim):
        assert release.wait(5)
        return send_once(receiver.client, claim, receiver.keys)

    settings = replace(service.settings, workers=2, circuit_breaker_enabled=True)
    with open_scheduler(settings) as conn, ThreadPoolExecutor(2) as pool:
        dispatcher = Dispatcher(conn, settings, pool, send, Event())
        dispatcher.step()  # Keep the first worker busy so submit tries to start a second.
        probe = accept(service)
        endpoint = delivery(service, probe)['endpoint_id']
        circuit = dispatcher.circuit_breaker.circuits[endpoint] = Circuit('OPEN', 5)
        with patch.object(Thread, 'start', side_effect=RuntimeError("can't start new thread")):
            dispatcher.step()
        release.set()
        with pytest.raises(SchedulerError, match='Submission failed'):
            dispatcher.run()
    assert not dispatcher.pending and circuit.state == 'OPEN'
    assert delivery(service, first)['state'] == 'succeeded' and delivery(service, probe)['state'] == 'leased'
    assert observed(receiver) == {'inbox': 1, 'effects': 1, 'arrivals': 1}


def test_concurrent_duplicates_one_committed_effect(receiver):
    id = uuid4()
    barrier = Barrier(2)
    def send():
        barrier.wait(timeout=3)
        return signed(receiver, id)
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(send) for _ in range(2)]
        assert [f.result().status_code for f in futures] == [204, 204]
    assert observed(receiver) == {'inbox': 1, 'effects': 1, 'arrivals': 2}


def test_retry_overlaps_held_reply_and_stale_settlement_cannot_close_claim_two(service, receiver, settings):
    target = accept(service)
    configure_fault(receiver.conn, receiver.endpoint, gate_once=True)
    receiver.client.timeout = 5
    with ThreadPoolExecutor(1) as pool:
        try:
            with open_scheduler(settings) as previous:
                old = claim_one(previous, replace(settings, lease_seconds=1))
                pending = pool.submit(send_once, receiver.client, old, receiver.keys)
                end = monotonic() + 3
                while not receiver.conn.execute('SELECT gate_entered FROM faults').fetchone()['gate_entered']:
                    assert monotonic() < end
                    sleep(0.01)
                assert observed(receiver) == {'inbox': 1, 'effects': 1, 'arrivals': 1}
            # Losing the session does not cancel the HTTP operation.
            with open_scheduler(settings) as replacement:
                while not sweep(replacement, settings, lambda *_: 0):
                    assert monotonic() < end
                    sleep(0.01)
                new = claim_one(replacement, settings)
                assert new.id == old.id and new.claim_number == 2
                result = send_once(receiver.client, new, receiver.keys)
                assert result.status == 204 and not pending.done()
                assert observed(receiver) == {'inbox': 1, 'effects': 1, 'arrivals': 2}
        finally:
            configure_fault(receiver.conn, receiver.endpoint, release=True)
        late = pending.result(timeout=2)
        assert late.status == 204

    # Deliberately present the old result on a healthy lock holder while claim 2 is live.
    with open_scheduler(settings) as conn:
        history = 'SELECT * FROM attempts ORDER BY claim_number'
        before, attempts = delivery(service, target), conn.execute(history).fetchall()
        assert attempts[0]['outcome'] == 'lease_expired' and attempts[1]['finished_at'] is None
        assert attempts[0]['lease_until'] <= attempts[0]['finished_at'] <= attempts[1]['claimed_at']
        assert not settle(conn, old, late, settings)
        assert delivery(service, target) == before and conn.execute(history).fetchall() == attempts
        assert settle(conn, new, result, settings)
    assert delivery(service, target)['state'] == 'succeeded'


def test_rollback_after_inbox_insert_then_success(receiver):
    id = uuid4()
    receiver.conn.execute('ALTER TABLE business ADD CONSTRAINT fail_effect CHECK (effects = 0)')
    try:
        assert signed(receiver, id).status_code == 500
        assert observed(receiver) == {'inbox': 0, 'effects': 0, 'arrivals': 1}
    finally:
        receiver.conn.execute('ALTER TABLE business DROP CONSTRAINT fail_effect')
    assert signed(receiver, id).status_code == 204
    assert observed(receiver) == {'inbox': 1, 'effects': 1, 'arrivals': 2}


def test_reject_tampering_before_verified_arrival(receiver, service):
    path = receiver.path
    now = int(time())
    h = signed_headers(receiver.secret, now, path, receiver.endpoint, uuid4(), RAW)

    def reject(url=path, headers=h, raw=RAW):
        assert receiver.client.post(url, content=raw, headers=headers).status_code in (401, 404)

    reject(raw=RAW + b' ')
    for url in (path + 'x', path + '?a=1', path.replace('primary', '%70rimary'),
                path.replace(service.alpha, service.beta)):
        reject(url)
    reject(headers=list(h.items()) + [('Webhook-Signature', h['Webhook-Signature'])])
    reject(headers={k: v for k, v in h.items() if k != 'Webhook-Timestamp'})
    for key, value in [('Version', 'v2'), ('Timestamp', str(now - 1)), ('Signature', '0' * 64),
                       ('Endpoint-ID', str(uuid4())), ('Delivery-ID', str(uuid4()))]:
        reject(headers={**h, 'Webhook-' + key: value})
    for ts in (now - 301, now + 305):
        reject(headers=signed_headers(receiver.secret, ts, path, receiver.endpoint, uuid4(), RAW))
    reject(headers=signed_headers(receiver.secret, now, path, receiver.endpoint, uuid4().hex, RAW))
    reject(headers=signed_headers(service.tokens['alpha'].encode(), now, path, receiver.endpoint, uuid4(), RAW))
    assert receiver.client.post(path, headers=h, content=b' ' * 65537).status_code == 413
    assert observed(receiver) == {'inbox': 0, 'effects': 0, 'arrivals': 0}


def test_outage_preserves_one_shot_releases_connections_and_recovers(receiver):
    window = configure_fault(receiver.conn, receiver.endpoint, outage_seconds=10, slow_headers=0.3, commit_delay=0.1)
    assert signed(receiver).status_code == 503
    receiver.client.timeout = 0.1
    with pytest.raises(httpx.ReadTimeout):
        signed(receiver)
    assert observed(receiver) == {'inbox': 0, 'effects': 0, 'arrivals': 2}
    row = receiver.conn.execute('SELECT min(first_at) AS first, max(last_at) AS last FROM arrivals').fetchone()
    assert window['outage_start'] <= row['first'] <= row['last'] < window['outage_end']
    assert receiver.conn.execute('SELECT commit_delay FROM faults').fetchone()['commit_delay'] == 0.1
    stats = receiver.pool.get_stats()
    assert stats['pool_available'] == stats['pool_size']
    assert receiver.conn.execute('''SELECT count(*) AS n FROM pg_stat_activity
        WHERE datname = current_database() AND state = 'idle in transaction'
    ''').fetchone()['n'] == 0
    receiver.conn.execute('UPDATE faults SET outage_end = clock_timestamp()')
    receiver.client.timeout = 1
    assert signed(receiver).status_code == 204
    assert observed(receiver) == {'inbox': 1, 'effects': 1, 'arrivals': 3}


def test_faults_only_through_isolated_sql_and_default_off(receiver, monkeypatch):
    for params in ({'outage_seconds': -1}, {'outage_seconds': 31}, {'slow_headers': 31}, {'commit_delay': 31}):
        with pytest.raises(psycopg.errors.CheckViolation):
            configure_fault(receiver.conn, receiver.endpoint, **params)
    configure_fault(receiver.conn, receiver.endpoint, outage_seconds=10)
    monkeypatch.delenv('RECEIVER_FAULTS', raising=False)
    with TestClient(create_app(receiver.keys, receiver.url)) as client:
        headers = signed_headers(receiver.secret, int(time()), receiver.path, receiver.endpoint, uuid4(), RAW)
        assert client.post(receiver.path, content=RAW, headers=headers).status_code == 204
    monkeypatch.delenv('LOCAL_DEMO')
    with pytest.raises(ValueError):
        create_app(receiver.keys, receiver.url, faults_enabled=True)


@pytest.mark.parametrize('max_claims', [1, 2])
def test_lost_reply_respects_budget_and_keeps_one_effect(service, receiver, max_claims):
    id = accept(service)
    settings = replace(service.settings, max_claims=max_claims)
    old = claim_one(service.conn, settings)
    assert str(old.endpoint_id) == receiver.endpoint
    assert old.receiver_url == 'http://receiver:9000' + receiver.path
    configure_fault(receiver.conn, receiver.endpoint, commit_delay=0.4)
    with httpx.Client(timeout=0.15, trust_env=False) as client:
        outcome = send_once(client, old, receiver.keys)
    assert outcome.reason == 'timeout'
    assert settle(service.conn, old, outcome, settings, uniform=lambda *_: 0)
    assert observed(receiver) == {'inbox': 1, 'effects': 1, 'arrivals': 1}
    row = delivery(service, id)
    if max_claims == 1:
        assert row['state'] == 'dead' and row['last_outcome'] == 'attempt_limit'
        assert claim_one(service.conn, settings) is None
        return
    assert row['state'] == 'ready' and row['last_outcome'] == 'timeout'
    new = claim_one(service.conn, settings)
    assert new.id == old.id and new.endpoint_id == old.endpoint_id and new.raw_payload == old.raw_payload
    assert (old.claim_number, new.claim_number) == (1, 2)
    with make_client(1) as client:
        assert settle(service.conn, new, send_once(client, new, receiver.keys), settings)
    assert delivery(service, id)['state'] == 'succeeded'
    assert observed(receiver) == {'inbox': 1, 'effects': 1, 'arrivals': 2}
