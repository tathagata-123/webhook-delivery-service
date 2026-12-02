"""Accept a fresh event and show its committed lifecycle against the local HTTP fixture."""
import json
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from time import monotonic, sleep
from uuid import uuid4

import httpx

from app.dispatcher import Dispatcher, open_scheduler
from app.settings import load_settings
from app.worker import make_client, send_once


def main():
    settings = load_settings()
    secrets = json.loads(Path('.local/secrets.json').read_text())
    raw = b'{ "type": "phase2-live", "exact_bytes": true }\n'
    key = 'phase2-demo-' + uuid4().hex
    # Stop the standalone dispatcher before running this demo. Owning the same lock
    # makes the ready snapshot deterministic without changing a delivery's deadline.
    with open_scheduler(settings) as conn:
        with httpx.Client(base_url=os.environ.get('API_URL', 'http://127.0.0.1:8000'),
                          headers={'Authorization': 'Bearer ' + secrets['alpha_token']},
                          trust_env=False, timeout=10) as api:
            for alias in ('primary', 'backup'):
                api.post('/v1/endpoints', json={'alias': alias}).raise_for_status()
            headers = {'Idempotency-Key': key, 'Content-Type': 'application/json'}
            first = api.post('/v1/events', headers=headers, content=raw)
            assert first.status_code == 202
            receipt = first.json()
            print('accepted:', json.dumps(receipt))
            ids = [d['delivery_id'] for d in receipt['deliveries']]
            def snapshot():
                return conn.execute('''
                    SELECT id, state, generation, claim_count, last_status, last_outcome
                    FROM deliveries WHERE id = ANY(%s::uuid[]) ORDER BY id
                ''', (ids,)).fetchall()
            rows = snapshot()
            assert all(row['state'] == 'ready' for row in rows)
            print('ready:', json.dumps(rows, default=str))
            leased = set()
            stop = Event()
            with make_client(settings.workers) as client, ThreadPoolExecutor(max_workers=settings.workers) as executor:
                dispatcher = Dispatcher(conn, settings, executor,
                                        lambda claim: send_once(client, claim, secrets), stop)
                try:
                    end = monotonic() + 45
                    while monotonic() < end:
                        dispatcher.step()
                        rows = snapshot()
                        for row in rows:
                            if row['state'] == 'leased' and row['id'] not in leased:
                                leased.add(row['id'])
                                print('leased:', json.dumps(row, default=str))
                        if all(row['state'] == 'succeeded' for row in rows):
                            break
                        sleep(0.02)  # No transaction is open here.
                    assert all(row['state'] == 'succeeded' for row in rows), rows
                    assert len(leased) == len(ids), 'Fixture delay should expose every leased state'
                finally:
                    stop.set()
                    dispatcher.run()
            print('succeeded:', json.dumps(rows, default=str))
            for id in ids:
                response = api.get('/v1/deliveries/' + id)
                response.raise_for_status()
                detail = response.json()
                assert detail['attempts'][-1]['status'] == 204
                assert detail['attempts'][-1]['finished_at'] is not None
                print('durable history:', json.dumps(detail))
            repeated = api.post('/v1/events', headers=headers, content=raw)
            assert repeated.status_code == 202 and repeated.json() == receipt
            stored = conn.execute('SELECT raw_payload FROM events WHERE id = %s', (receipt['event_id'],)).fetchone()
            assert stored['raw_payload'] == raw
    print('Delivery demo passed: fresh 202, ready -> leased -> succeeded, signed HTTP 204, durable attempts, stable receipt.')


if __name__ == '__main__':
    main()
