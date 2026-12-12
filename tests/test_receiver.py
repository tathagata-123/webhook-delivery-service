import socket
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier, Thread
from time import monotonic, sleep, time
from types import SimpleNamespace
from uuid import uuid4

import httpx
import psycopg
import pytest
import uvicorn
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row

from app.queue_store import claim_one, settle, sweep
from app.signing import signed_headers
from app.worker import make_client, send_once
from receiver.app import create_app
from scripts.isolated import configure_fault, disposable_database
from tests.test_intake import RAW, create
from tests.test_queue import accept, delivery, expire


@pytest.fixture(scope='session')
def receiver_database():
    with disposable_database() as url:
        with psycopg.connect(url) as conn:
            conn.execute(Path('sql/receiver.sql').read_text())
        yield url


@pytest.fixture
def receiver(receiver_database, service, monkeypatch):
    keys = {service.alpha: 'alpha-test-signing', service.beta: 'beta-test-signing'}
    endpoint = create(service).json()['endpoint_id']
    path = f'/hooks/{service.alpha}/primary'
    app = create_app(keys, receiver_database, faults_enabled=True)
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
    with psycopg.connect(receiver_database, autocommit=True, row_factory=dict_row) as conn:
        conn.execute('TRUNCATE inbox, business, arrivals, faults')
        thread.start()
        try:
            with httpx.Client(base_url='http://receiver:9000', trust_env=False, timeout=3) as client:
                end = monotonic() + 5
                while not server.started and monotonic() < end:
                    sleep(0.01)
                assert server.started and client.get('/healthz').status_code == 200
                yield SimpleNamespace(client=client, conn=conn, endpoint=endpoint, path=path, keys=keys,
                                      secret=keys[service.alpha].encode(), url=receiver_database, pool=app.state.pool)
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
    for url in (path + 'x', path + '/', path + '?a=1', path.replace('primary', '%70rimary'),
                path.replace(service.alpha, service.beta), path.replace(service.alpha, service.alpha.upper())):
        reject(url)
    for key, value in h.items():
        reject(headers=list(h.items()) + [(key, value)])
        if key.startswith('Webhook-'):
            reject(headers={k: v for k, v in h.items() if k != key})
    for key, value in [('Version', 'v2'), ('Timestamp', str(now - 1)), ('Signature', '0' * 64),
                       ('Endpoint-ID', str(uuid4())), ('Delivery-ID', str(uuid4()))]:
        reject(headers={**h, 'Webhook-' + key: value})
    for ts in (now - 301, now + 305):
        reject(headers=signed_headers(receiver.secret, ts, path, receiver.endpoint, uuid4(), RAW))
    reject(headers=signed_headers(receiver.secret, now, path, receiver.endpoint.replace('-', ''), uuid4(), RAW))
    reject(headers=signed_headers(receiver.secret, now, path, receiver.endpoint, uuid4().hex, RAW))
    reject(headers=signed_headers(service.tokens['alpha'].encode(), now, path, receiver.endpoint, uuid4(), RAW))
    assert receiver.client.post(path, headers=h, content=b' ' * 65537).status_code == 413
    assert observed(receiver) == {'inbox': 0, 'effects': 0, 'arrivals': 0}


def test_outage_precedes_business_and_preserves_one_shot(receiver):
    window = configure_fault(receiver.conn, receiver.endpoint, outage_seconds=10, commit_delay=0.25)
    id = uuid4()
    for _ in range(2):
        assert signed(receiver, id).status_code == 503
    assert observed(receiver) == {'inbox': 0, 'effects': 0, 'arrivals': 2}
    row = receiver.conn.execute('SELECT first_at, last_at FROM arrivals').fetchone()
    assert window['outage_start'] <= row['first_at'] <= row['last_at'] < window['outage_end']
    assert receiver.conn.execute('SELECT commit_delay FROM faults').fetchone()['commit_delay'] == 0.25


def test_slow_outage_holds_no_connection_and_recovers(receiver):
    configure_fault(receiver.conn, receiver.endpoint, outage_seconds=10, slow_headers=0.25)
    receiver.client.timeout = 0.05
    with pytest.raises(httpx.ReadTimeout):
        signed(receiver)
    assert observed(receiver) == {'inbox': 0, 'effects': 0, 'arrivals': 1}
    stats = receiver.pool.get_stats()
    assert stats['pool_available'] == stats['pool_size']
    assert receiver.conn.execute('''SELECT count(*) AS n FROM pg_stat_activity
        WHERE datname = current_database() AND state = 'idle in transaction'
    ''').fetchone()['n'] == 0
    receiver.conn.execute('UPDATE faults SET outage_end = clock_timestamp()')
    receiver.client.timeout = 1
    assert signed(receiver).status_code == 204
    assert observed(receiver) == {'inbox': 1, 'effects': 1, 'arrivals': 2}


def test_faults_only_through_isolated_sql_and_default_off(receiver, monkeypatch):
    from fastapi.testclient import TestClient
    assert receiver.client.post('/_local/faults/' + receiver.endpoint, json={}).status_code == 404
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


def test_gate_after_commit_and_expired_return(receiver, service, conn, settings):
    id = accept(service)
    claim = claim_one(conn, settings)
    configure_fault(receiver.conn, receiver.endpoint, gate_once=True)
    with ThreadPoolExecutor(max_workers=1) as executor, make_client(1) as client:
        pending = executor.submit(send_once, client, claim, receiver.keys)
        end = monotonic() + 2
        entered = False
        while monotonic() < end:
            entered = receiver.conn.execute('SELECT gate_entered FROM faults').fetchone()['gate_entered']
            if entered:
                break
            sleep(0.01)
        try:
            assert entered and not pending.done() and observed(receiver)['effects'] == 1
            expire(service, id)
            assert sweep(conn, settings, lambda *_: 0) == 1
        finally:
            configure_fault(receiver.conn, receiver.endpoint, release=True)
        late = pending.result(timeout=2)
        assert late.status == 204 and not settle(conn, claim, late, settings)
        retry = claim_one(conn, settings)
        assert retry.id == claim.id and retry.claim_number == 2
        assert settle(conn, retry, send_once(client, retry, receiver.keys), settings)
        assert delivery(service, id)['state'] == 'succeeded'
    assert observed(receiver) == {'inbox': 1, 'effects': 1, 'arrivals': 2}


@pytest.mark.parametrize('max_claims', [1, 2])
def test_lost_reply_respects_budget_and_keeps_one_effect(service, receiver, max_claims):
    id = accept(service)
    settings = replace(service.settings, max_claims=max_claims)
    old = claim_one(service.conn, settings)
    assert str(old.endpoint_id) == receiver.endpoint
    assert old.receiver_url == 'http://receiver:9000' + receiver.path
    configure_fault(receiver.conn, receiver.endpoint, commit_delay=0.25)
    with httpx.Client(timeout=0.05, trust_env=False) as client:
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


def test_initialize_restricted_roles_repeat_safely(service, receiver_database, monkeypatch):
    from fastapi.testclient import TestClient
    from app.api import create_app as sender_app
    from scripts import init_receiver
    from psycopg.conninfo import conninfo_to_dict
    from tests.test_intake import headers
    prefix = 'test_' + uuid4().hex
    roles = [prefix + '_sender', prefix + '_receiver']
    variables = list(init_receiver.ROLES.values())
    monkeypatch.setattr(init_receiver, 'ROLES', dict(zip(roles, variables, strict=True)))
    for variable in variables:
        monkeypatch.setenv(variable, 'isolated-test-password')
    monkeypatch.setenv('ADMIN_DATABASE_URL', service.settings.database_url)
    monkeypatch.setenv('RECEIVER_DATABASE', conninfo_to_dict(receiver_database)['dbname'])
    with psycopg.connect(receiver_database, autocommit=True) as observer:
        observer.execute('TRUNCATE inbox, business, arrivals, faults')
        try:
            init_receiver.main()
            key = (uuid4(), uuid4())
            observer.execute('INSERT INTO inbox (endpoint_id, delivery_id) VALUES (%s, %s)', key)
            init_receiver.main()
            assert observer.execute('SELECT endpoint_id, delivery_id FROM inbox').fetchone() == key
            with pytest.raises(psycopg.OperationalError):
                psycopg.connect(make_conninfo(receiver_database, user=roles[0], password='isolated-test-password'))
            with psycopg.connect(make_conninfo(service.settings.database_url, user=roles[1],
                                               password='isolated-test-password'), autocommit=True) as conn:
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    conn.execute('SELECT * FROM deliveries')
            with psycopg.connect(make_conninfo(receiver_database, user=roles[1],
                                               password='isolated-test-password'), autocommit=True) as conn:
                assert conn.execute('SELECT count(*) FROM inbox').fetchone()[0] == 1
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    conn.execute('UPDATE faults SET released = true')
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    conn.execute('DELETE FROM inbox')
            runtime_url = make_conninfo(service.settings.database_url, user=roles[0], password='isolated-test-password')
            with TestClient(sender_app(replace(service.settings, database_url=runtime_url))) as client:
                result = client.post('/v1/endpoints', headers=headers(service), json={
                    'url': f'http://receiver:9000/hooks/{service.alpha}/orders', 'event_types': ['order_created']})
                assert result.status_code == 201
                result = client.post('/v1/events', headers=headers(service), content=RAW)
                assert result.status_code == 202 and len(result.json()['deliveries']) == 1
                assert client.get('/readyz').status_code == 200
            with psycopg.connect(runtime_url, autocommit=True, row_factory=dict_row) as conn:
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    conn.execute(sql.SQL('SET ROLE {}').format(sql.Identifier(roles[1])))
                for table in ('endpoints', 'events', 'subscriptions'):
                    assert conn.execute('SELECT * FROM ' + table).fetchone()
                    for statement in (f'UPDATE {table} SET tenant_id = tenant_id', f'DELETE FROM {table}'):
                        with pytest.raises(psycopg.errors.InsufficientPrivilege):
                            conn.execute(statement)
                claim = claim_one(conn, service.settings)
                assert claim is not None
        finally:
            for role in roles:
                for conn in (service.conn, observer):
                    conn.execute(sql.SQL('DROP OWNED BY {}').format(sql.Identifier(role)))
                service.conn.execute(sql.SQL('DROP ROLE IF EXISTS {}').format(sql.Identifier(role)))
