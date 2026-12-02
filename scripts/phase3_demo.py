"""Bounded fresh-event demo. Stop the standalone dispatcher; enable local receiver faults."""
import json
import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Event
from time import monotonic, sleep
from uuid import UUID, uuid4

import httpx
import psycopg
from psycopg.rows import dict_row

from app.dispatcher import Dispatcher, open_scheduler
from app.settings import load_settings
from app.worker import make_client, send_once


def main():
    settings = replace(load_settings(), workers=2, tenant_concurrency=1, endpoint_concurrency=1,
                       scheduling_policy='fair', max_claims=1, lease_seconds=30)
    secrets = json.loads(Path('.local/secrets.json').read_text())
    raw = b'{ "type": "phase3-fresh", "exact_bytes": true }\n'
    with open_scheduler(settings) as conn, psycopg.connect(
            os.environ['RECEIVER_READER_URL'], autocommit=True, row_factory=dict_row) as reader:
        if conn.execute("SELECT count(*) AS n FROM deliveries WHERE state IN ('ready', 'leased')").fetchone()['n']:
            raise SystemExit('Drain existing outstanding work with the normal dispatcher before this demo.')
        with httpx.Client(base_url=os.environ['API_URL'], trust_env=False, timeout=10) as api, \
                httpx.Client(base_url='http://receiver:9000', trust_env=False, timeout=10) as control:
            def auth(tenant):
                return {'Authorization': 'Bearer ' + secrets[tenant + '_token'], 'Content-Type': 'application/json'}
            def fault(endpoint, **body):
                response = control.post('/_local/faults/' + str(endpoint), json=body,
                                        headers={'X-Control-Token': os.environ['RECEIVER_CONTROL_TOKEN']})
                response.raise_for_status()
            def publish(tenant):
                h = {**auth(tenant), 'Idempotency-Key': 'phase3-' + uuid4().hex}
                first = api.post('/v1/events', content=raw, headers=h)
                first.raise_for_status()
                duplicate = api.post('/v1/events', content=raw, headers=h)
                assert first.json() == duplicate.json() and duplicate.status_code == 202
                return first.json()
            for tenant in ('alpha', 'beta'):
                api.post('/v1/endpoints', headers=auth(tenant), json={'alias': 'primary'}).raise_for_status()
            quotas = conn.execute('SELECT name, token_rate, token_burst, backlog_cap FROM tenants ORDER BY name').fetchall()
            print('demo settings:', json.dumps({'W': 2, 'tenant_slots': 1, 'endpoint_slots': 1,
                'policy': 'fair', 'max_claims': 1, 'global_cap': settings.global_cap, 'provisioned_quotas': quotas}, default=str))
            activated = conn.execute('SELECT id, tenant_id FROM endpoints ORDER BY id').fetchall()
            alpha = UUID(next(t['id'] for t in settings.tenants if t['name'] == 'alpha'))
            for endpoint in activated:
                fault(endpoint['id'], slow_headers=0.4 if endpoint['tenant_id'] == alpha else 0)
            baseline_effects = reader.execute('SELECT COALESCE(sum(effects), 0) AS n FROM business').fetchone()['n']
            stop = Event()
            with make_client(2) as client, ThreadPoolExecutor(max_workers=2) as executor:
                dispatcher = Dispatcher(conn, settings, executor, lambda c: send_once(client, c, secrets), stop)
                def drive(ids):
                    end = monotonic() + 20
                    while monotonic() < end:
                        dispatcher.step()
                        rows = conn.execute('''
                            SELECT id, tenant_id, endpoint_id, state, run, generation, claim_count, last_outcome
                            FROM deliveries WHERE id = ANY(%s::uuid[]) ORDER BY created_at, id
                        ''', (ids,)).fetchall()
                        if all(r['state'] in ('succeeded', 'dead') for r in rows) and not dispatcher.pending:
                            return rows
                        sleep(0.01)
                    raise AssertionError('Demo did not finish within 20 seconds')
                try:
                    receipts = [(tenant, publish(tenant)) for tenant in ('alpha', 'alpha', 'beta', 'beta')]
                    ids = [d['delivery_id'] for _, receipt in receipts for d in receipt['deliveries']]
                    rows = drive(ids)
                    assert all(r['state'] == 'succeeded' for r in rows)
                    trace = conn.execute('''
                        SELECT t.name, a.delivery_id, a.generation, a.claimed_at, a.finished_at,
                               EXTRACT(EPOCH FROM a.claimed_at - d.created_at) AS first_claim_seconds
                        FROM attempts a JOIN deliveries d ON d.id = a.delivery_id JOIN tenants t ON t.id = d.tenant_id
                        WHERE d.id = ANY(%s::uuid[]) ORDER BY a.claimed_at
                    ''', (ids,)).fetchall()
                    assert any(r['name'] == 'beta' and r['finished_at'] < min(
                        a['finished_at'] for a in trace if a['name'] == 'alpha') for r in trace)
                    print('two tenant trace:', json.dumps(trace, default=str))
                    print('two tenant result:', json.dumps({'succeeded': len(rows), 'peak_futures': dispatcher.peak}))
                    for endpoint in activated:
                        fault(endpoint['id'])
                    primary = next(b for b in settings.bindings if b.tenant_id == alpha and b.alias == 'primary')
                    fault(primary.id, commit_delay=6)  # Commit, then exceed the worker's 5-second read timeout once.
                    receipt = publish('alpha')
                    lost_ids = [d['delivery_id'] for d in receipt['deliveries']]
                    lost = next(d['delivery_id'] for d in receipt['deliveries'] if d['alias'] == 'primary')
                    before = drive(lost_ids)
                    row = next(r for r in before if str(r['id']) == lost)
                    assert row['state'] == 'dead' and row['generation'] == 1
                    h = {**auth('alpha'), 'X-Operator-Token': secrets['operator_token']}
                    path = '/v1/deliveries/' + lost + '/replay'
                    body = {'expected_run': 1, 'reason': 'Lost reply demonstration'}
                    command = api.post(path, headers=h, json=body)
                    assert command.status_code == 202
                    after = drive([lost])[0]
                    assert after['state'] == 'succeeded' and after['generation'] == 2 and after['run'] == 2
                    assert api.post(path, headers=h, json=body).json() == command.json()
                    evidence = reader.execute('''
                        SELECT a.delivery_id, a.requests, i.committed_at FROM arrivals a
                        JOIN inbox i USING (endpoint_id, delivery_id) WHERE delivery_id = %s
                    ''', (lost,)).fetchone()
                    assert evidence['requests'] == 2
                    total = reader.execute('SELECT COALESCE(sum(effects), 0) AS n FROM business').fetchone()['n']
                    assert total - baseline_effects == len(ids) + len(lost_ids)
                    assert conn.execute('SELECT raw_payload FROM events WHERE id = %s', (receipt['event_id'],)).fetchone()['raw_payload'] == raw
                    print('lost reply then replay:', json.dumps({'before': row, 'after': after,
                        'receiver': evidence, 'new_business_effects': total - baseline_effects,
                        'unique_new_deliveries': len(ids) + len(lost_ids)}, default=str))
                finally:
                    stop.set()
                    dispatcher.run()
                    for endpoint in activated:
                        fault(endpoint['id'])
    print('Fairness and replay demo passed: two tenants, bounded fair starts, actual HTTP, stable replay ID and one effect per key.')


if __name__ == '__main__':
    main()
