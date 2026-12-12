import json
import os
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

from app.queue_store import claim_one, settle
from app.signing import signed_headers
from app.worker import send_once
from receiver.app import create_app
from tests.test_intake import RAW
from tests.test_queue import accept, delivery


@pytest.fixture(scope='session')
def receiver_database(database_url):
    # A second disposable database, never the sender fixture or installed receiver.
    admin_url = os.environ['TEST_DATABASE_URL']
    name = 'webhook_receiver_test_' + uuid4().hex
    with psycopg.connect(admin_url, autocommit=True) as conn:
        conn.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)))
    url = make_conninfo(admin_url, dbname=name)
    try:
        with psycopg.connect(url, autocommit=True) as conn:
            conn.execute(Path('sql/receiver.sql').read_text())
        yield url
    finally:
        with psycopg.connect(admin_url, autocommit=True) as conn:
            conn.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(name)))


@pytest.fixture
def receiver(receiver_database, settings):
    secrets = json.loads(Path('.local/secrets.json').read_text())
    binding = settings.bindings[0]
    config = {'routes': {'/alpha/primary': {'endpoint_id': str(binding.id), 'secret': secrets[binding.secret_ref]}},
              'control_token': 'test-only-control'}
    app = create_app(config, receiver_database, faults_enabled=True)
    sock = socket.socket()
    sock.bind(('127.0.0.1', 0))
    server = uvicorn.Server(uvicorn.Config(app, log_level='error', access_log=False))
    thread = Thread(target=server.run, kwargs={'sockets': [sock]})
    with psycopg.connect(receiver_database, autocommit=True, row_factory=dict_row) as conn:
        conn.execute('TRUNCATE inbox, business, arrivals, faults')
        thread.start()
        try:
            with httpx.Client(base_url=f'http://127.0.0.1:{sock.getsockname()[1]}', trust_env=False, timeout=3) as client:
                end = monotonic() + 5
                while not server.started and monotonic() < end:
                    sleep(0.01)
                assert server.started
                yield SimpleNamespace(client=client, conn=conn, binding=binding, secret=secrets[binding.secret_ref],
                                      app=app, config=config, url=receiver_database)
        finally:
            server.should_exit = True
            thread.join(5)
            assert not thread.is_alive()
            sock.close()


def control(receiver, **body):
    return receiver.client.post('/_local/faults/' + str(receiver.binding.id), json=body,
                                headers={'X-Control-Token': 'test-only-control'})


def signed(receiver, id=None, raw=RAW, timestamp=None, changes=None):
    id = id or uuid4()
    h = signed_headers(receiver.secret.encode(), int(time()) if timestamp is None else timestamp,
                       receiver.binding.id, id, raw)
    h.update(changes or {})
    return receiver.client.post('/alpha/primary', content=raw, headers=h)


def observed(receiver):
    return receiver.conn.execute('''SELECT
        (SELECT count(*) FROM inbox) AS inbox,
        (SELECT COALESCE(sum(effects), 0) FROM business) AS effects,
        (SELECT COALESCE(sum(requests), 0) FROM arrivals) AS arrivals''').fetchone()


def test_concurrent_duplicates_one_committed_effect(receiver):
    id = uuid4()
    barrier = Barrier(2)
    def send():
        barrier.wait()
        return signed(receiver, id)
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(send) for _ in range(2)]
        assert [f.result().status_code for f in futures] == [204, 204]
    assert observed(receiver) == {'inbox': 1, 'effects': 1, 'arrivals': 2}


def test_rollback_after_inbox_insert_then_success(receiver):
    assert control(receiver, rollback_once=True).status_code == 200
    id = uuid4()
    assert signed(receiver, id).status_code == 503
    assert observed(receiver) == {'inbox': 0, 'effects': 0, 'arrivals': 1}
    assert signed(receiver, id).status_code == 204
    assert observed(receiver) == {'inbox': 1, 'effects': 1, 'arrivals': 2}


@pytest.mark.parametrize('change', ['bytes', 'endpoint', 'delivery', 'timestamp', 'version', 'stale', 'future', 'duplicate_header'])
def test_reject_tampering_before_business_or_verified_arrival(receiver, change):
    h = signed_headers(receiver.secret.encode(), int(time()), receiver.binding.id, uuid4(), RAW)
    raw = RAW
    if change == 'bytes':
        raw += b' '
    elif change in ('endpoint', 'delivery'):
        h['Webhook-' + change.title() + '-ID'] = str(uuid4())
    elif change == 'timestamp':
        h['Webhook-Timestamp'] = str(int(time()) - 1)
    elif change == 'version':
        h['Webhook-Version'] = 'v2'
    elif change in ('stale', 'future'):
        h = signed_headers(receiver.secret.encode(), int(time()) + (-301 if change == 'stale' else 301), receiver.binding.id, uuid4(), RAW)
    else:
        h = list(h.items()) + [('Webhook-Delivery-ID', str(uuid4()))]
    assert receiver.client.post('/alpha/primary', content=raw, headers=h).status_code == 401
    assert observed(receiver) == {'inbox': 0, 'effects': 0, 'arrivals': 0}


def test_scripted_errors_precede_business_commit(receiver):
    assert control(receiver, statuses=[429, 503, 400]).status_code == 200
    id = uuid4()
    for status in (429, 503, 400):
        response = signed(receiver, id)
        assert response.status_code == status
        assert observed(receiver)['inbox'] == observed(receiver)['effects'] == 0
    assert signed(receiver, id).status_code == 204
    assert observed(receiver) == {'inbox': 1, 'effects': 1, 'arrivals': 4}


def test_scripted_error_delays_headers_without_committing_business(receiver):
    assert control(receiver, statuses=[503], slow_headers=0.2).status_code == 200
    receiver.client.timeout = 0.04
    with pytest.raises(httpx.ReadTimeout):
        signed(receiver)
    assert observed(receiver) == {'inbox': 0, 'effects': 0, 'arrivals': 1}
    # Waiting for headers holds no receiver transaction or connection.
    assert receiver.conn.execute('''SELECT count(*) AS n FROM pg_stat_activity
        WHERE datname = current_database() AND state = 'idle in transaction'
    ''').fetchone()['n'] == 0
    receiver.client.timeout = 1
    assert signed(receiver).status_code == 204
    assert observed(receiver) == {'inbox': 1, 'effects': 1, 'arrivals': 2}


def test_receiver_controls_auth_bounds_and_default_off(receiver, monkeypatch):
    path = '/_local/faults/' + str(receiver.binding.id)
    assert receiver.client.post(path, json={}).status_code == 403
    assert control(receiver, statuses=[503] * 33).status_code == 422
    assert control(receiver, slow_headers=31).status_code == 422
    assert control(receiver, rollback_once='true').status_code == 422
    from fastapi.testclient import TestClient
    monkeypatch.delenv('RECEIVER_FAULTS', raising=False)
    with TestClient(create_app(receiver.config, receiver.url)) as client:
        assert client.post(path, headers={'X-Control-Token': 'test-only-control'}, json={}).status_code == 404
    monkeypatch.delenv('LOCAL_DEMO')
    with pytest.raises(ValueError):
        create_app(receiver.config, receiver.url, faults_enabled=True)
    h = signed_headers(receiver.secret.encode(), int(time()), receiver.binding.id, uuid4(), RAW)
    assert receiver.client.post('/alpha/primary', headers=h, content=b' ' * 65537).status_code == 413
    assert observed(receiver)['effects'] == 0


def test_one_shot_gate_is_externally_observable_and_releasable(receiver):
    assert control(receiver, gate_once=True).status_code == 200
    with ThreadPoolExecutor(max_workers=1) as executor:
        pending = executor.submit(signed, receiver)
        end = monotonic() + 2
        entered = False
        while monotonic() < end:
            entered = receiver.conn.execute('SELECT gate_entered FROM faults').fetchone()['gate_entered']
            if entered:
                break
            sleep(0.01)
        try:
            assert entered and not pending.done() and observed(receiver)['effects'] == 1
        finally:
            assert control(receiver, release=True).status_code == 200
        assert pending.result(timeout=2).status_code == 204
    assert signed(receiver).status_code == 204  # Gate was consumed exactly once.


@pytest.mark.parametrize('max_claims', [1, 2])
def test_lost_reply_respects_budget_and_keeps_one_effect(service, receiver, max_claims):
    id = accept(service)
    settings = replace(service.settings, max_claims=max_claims)
    old = claim_one(service.conn, settings)
    assert old.endpoint_id == receiver.binding.id
    old = replace(old, receiver_url=str(receiver.client.base_url.join('/alpha/primary')))
    assert control(receiver, commit_delay=0.25).status_code == 200
    with httpx.Client(timeout=0.05, trust_env=False) as client:
        outcome = send_once(client, old, {old.secret_ref: receiver.secret})
    assert outcome.category == 'timeout'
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
    assert new.generation == old.generation + 1 and new.claim_number == 2
    new = replace(new, receiver_url=old.receiver_url)
    with httpx.Client(timeout=1, trust_env=False) as client:
        assert settle(service.conn, new, send_once(client, new, {new.secret_ref: receiver.secret}), settings)
    assert delivery(service, id)['state'] == 'succeeded'
    assert observed(receiver) == {'inbox': 1, 'effects': 1, 'arrivals': 2}


def test_slow_headers_keep_remote_work_after_timeout(receiver):
    assert control(receiver, slow_headers=0.15).status_code == 200
    receiver.client.timeout = 0.03
    with pytest.raises(httpx.ReadTimeout):
        signed(receiver)
    assert observed(receiver)['effects'] == 1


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
                    conn.execute('DELETE FROM inbox')
            with psycopg.connect(make_conninfo(service.settings.database_url, user=roles[0], password='isolated-test-password'), autocommit=True) as conn:
                conn.execute('SELECT * FROM deliveries')
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    conn.execute(sql.SQL('SET ROLE {}').format(sql.Identifier(roles[1])))
            runtime_url = make_conninfo(service.settings.database_url, user=roles[0], password='isolated-test-password')
            with TestClient(sender_app(replace(service.settings, database_url=runtime_url))) as client:
                result = client.post('/v1/endpoints', headers=headers(service), json={
                    'alias': 'primary', 'event_types': ['order.created']})
                assert result.status_code == 201
                result = client.post('/v1/events', headers=headers(service), content=b'{"type":"order.created"}')
                assert result.status_code == 202 and len(result.json()['deliveries']) == 1
        finally:
            for role in roles:
                for conn in (service.conn, observer):
                    conn.execute(sql.SQL('DROP OWNED BY {}').format(sql.Identifier(role)))
                service.conn.execute(sql.SQL('DROP ROLE IF EXISTS {}').format(sql.Identifier(role)))
