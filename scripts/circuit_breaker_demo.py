"""Disposable PostgreSQL + real signed HTTP; uses the receiver's existing faults API."""
import json
import os
import socket
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic, sleep
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import httpx
import psycopg
from fastapi.testclient import TestClient
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.rows import dict_row

from app.api import create_app
from app.dispatcher import Dispatcher, open_scheduler
from app.settings import load_settings
from app.worker import make_client, send_once


@contextmanager
def receiver_process(settings, database_url, secrets):
    config = {'control_token': 'isolated-circuit-demo', 'routes': {
        urlsplit(b.url).path: {'endpoint_id': str(b.id), 'secret': secrets[b.secret_ref]}
        for b in settings.bindings}}
    with TemporaryDirectory() as directory, socket.socket() as sock:
        path = Path(directory) / 'receiver.json'
        path.write_text(json.dumps(config))
        sock.bind(('127.0.0.1', 0))
        url = f'http://127.0.0.1:{sock.getsockname()[1]}'
        process = subprocess.Popen([sys.executable, '-m', 'uvicorn', 'receiver.app:create_app',
            '--factory', '--fd', str(sock.fileno()), '--no-access-log', '--log-level', 'error'],
            pass_fds=(sock.fileno(),), env={**os.environ, 'RECEIVER_DATABASE_URL': database_url,
                'RECEIVER_CONFIG': str(path), 'LOCAL_DEMO': '1', 'RECEIVER_FAULTS': '1'})
        try:
            with httpx.Client(base_url=url, trust_env=False, timeout=2) as client:
                end = monotonic() + 10
                while monotonic() < end:
                    if process.poll() is not None:
                        raise RuntimeError('Demo receiver exited during startup')
                    try:
                        if client.get('/healthz').status_code == 200:
                            break
                    except httpx.TransportError:
                        pass
                    sleep(0.05)
                else:
                    raise RuntimeError('Demo receiver did not start')
                yield url, client, config['control_token']
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def demonstrate(settings, secrets, control, token):
    with TestClient(create_app(settings)) as api, open_scheduler(settings) as conn:
        endpoints = {}
        for tenant in ('alpha', 'beta'):
            headers = {'Authorization': 'Bearer ' + secrets[tenant + '_token']}
            response = api.post('/v1/endpoints', headers=headers, json={'alias': 'primary'})
            assert response.status_code == 201, response.text
            endpoints[tenant] = UUID(response.json()['endpoint_id'])
            for n in range(6):
                response = api.post('/v1/events', headers={**headers, 'Idempotency-Key': str(n)},
                                    json={'type': 'circuit.demo', 'number': n})
                assert response.status_code == 202, response.text

        def fault(tenant, **body):
            control.post('/_local/faults/' + str(endpoints[tenant]), json=body,
                         headers={'X-Control-Token': token}).raise_for_status()

        def rows():
            return conn.execute('''
                SELECT t.name AS tenant, d.id, d.state, d.generation, d.claim_count,
                       d.lease_until, d.available_at, d.deadline, d.last_outcome
                FROM deliveries d JOIN tenants t ON t.id = d.tenant_id ORDER BY t.name, d.created_at, d.id
            ''').fetchall()

        def show(phase):
            print(json.dumps({'demo_phase': phase, 'deliveries': rows()}, default=str), flush=True)

        fault('alpha', statuses=[503] * 32)
        fault('beta', slow_headers=0.1)
        stop = Event()
        with make_client(settings.workers) as client, ThreadPoolExecutor(max_workers=settings.workers) as executor:
            d = Dispatcher(conn, settings, executor, lambda c: send_once(client, c, secrets), stop)

            def drive_until(condition):
                end = monotonic() + 15
                while monotonic() < end:
                    d.step()
                    if condition():
                        return
                    sleep(settings.poll_interval)
                raise AssertionError('Demo phase did not complete within 15 seconds')

            def state():
                circuit = d.circuit_breaker.circuits.get(endpoints['alpha'])
                return circuit.state if circuit else 'CLOSED'

            try:
                show('initial: 12 ready deliveries')
                drive_until(lambda: state() == 'OPEN')
                show('opened after two 503 responses')
                alpha_before = [r for r in rows() if r['tenant'] == 'alpha']
                beta_before = sum(r['state'] == 'succeeded' for r in rows() if r['tenant'] == 'beta')
                attempts = conn.execute('SELECT count(*) AS n FROM attempts a JOIN deliveries d ON d.id = a.delivery_id '
                                        'WHERE d.endpoint_id = %s', (endpoints['alpha'],)).fetchone()['n']
                assert attempts == 2 and beta_before < 6
                drive_until(lambda: all(r['state'] == 'succeeded' for r in rows() if r['tenant'] == 'beta'))
                assert state() == 'OPEN' and [r for r in rows() if r['tenant'] == 'alpha'] == alpha_before
                assert conn.execute('SELECT count(*) AS n FROM attempts a JOIN deliveries d ON d.id = a.delivery_id '
                                    'WHERE d.endpoint_id = %s', (endpoints['alpha'],)).fetchone()['n'] == attempts
                show('healthy beta drained; alpha claims and timestamps unchanged')
                fault('alpha')
                print('Receiver alpha restored; waiting for the remaining cooldown.', flush=True)
                drive_until(lambda: state() == 'HALF_OPEN')
                assert len(d.pending) == 1
                show('exactly one recovery probe submitted')
                drive_until(lambda: state() == 'CLOSED')
                show('probe accepted; circuit closed and normal dispatch resumed')
                drive_until(lambda: not d.pending and all(r['state'] == 'succeeded' for r in rows()))
                show('finished: all 12 succeeded')
                assert conn.execute('SELECT count(*) AS n FROM attempts').fetchone()['n'] == 14
            finally:
                stop.set()
                d.run()
                fault('alpha')
                fault('beta')


def main():
    admin_url = os.environ['TEST_DATABASE_URL']
    if conninfo_to_dict(admin_url).get('dbname') != 'webhook_test':
        raise SystemExit('Use the isolated Compose test-db (webhook_test).')
    created = []
    with psycopg.connect(admin_url, autocommit=True) as admin:
        try:
            for kind in ('sender', 'receiver'):
                name = 'webhook_circuit_demo_' + kind + '_' + uuid4().hex
                admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)))
                created.append(name)
            sender_url, receiver_url = [make_conninfo(admin_url, dbname=name) for name in created]
            subprocess.run([sys.executable, '-m', 'scripts.bootstrap'], check=True,
                           env={**os.environ, 'DATABASE_URL': sender_url})
            with psycopg.connect(receiver_url, autocommit=True) as conn:
                conn.execute(Path('sql/receiver.sql').read_text())
            settings = replace(load_settings(), database_url=sender_url, workers=2, tenant_concurrency=1,
                endpoint_concurrency=1, scheduling_policy='fifo', retry_base=0, retry_cap=0,
                circuit_breaker_enabled=True, circuit_breaker_failure_threshold=2,
                circuit_breaker_cooldown_seconds=3, poll_interval=0.02, max_claims=5)
            secrets = json.loads(Path('.local/secrets.json').read_text())
            with receiver_process(settings, receiver_url, secrets) as (url, control, token):
                # These bindings exist only in the disposable DB; installed URLs are untouched.
                settings = replace(settings, bindings=tuple(
                    replace(b, url=url + urlsplit(b.url).path) for b in settings.bindings))
                demonstrate(settings, secrets, control, token)
            with psycopg.connect(receiver_url, row_factory=dict_row) as conn:
                evidence = conn.execute('''SELECT (SELECT count(*) FROM inbox) AS inbox,
                    (SELECT sum(effects) FROM business) AS effects,
                    (SELECT sum(requests) FROM arrivals) AS arrivals''').fetchone()
                assert evidence == {'inbox': 12, 'effects': 12, 'arrivals': 14}
                print('Receiver evidence:', json.dumps(evidence, default=str))
        finally:
            for name in reversed(created):
                admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(name)))
    print('Circuit breaker demo passed: healthy progress during OPEN, one probe, 12 succeeded / 14 attempts.')


if __name__ == '__main__':
    main()
