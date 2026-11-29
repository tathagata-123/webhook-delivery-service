"""Idempotent local demonstration. Prints receipts and queue rows, never secrets."""
import json
import os
from pathlib import Path

import httpx
import psycopg
from psycopg.rows import dict_row


def main():
    secrets = json.loads(Path('.local/secrets.json').read_text())
    base = os.environ.get('API_URL', 'http://127.0.0.1:8000')
    with httpx.Client(base_url=base, headers={'Authorization': 'Bearer ' + secrets['alpha_token']},
                      follow_redirects=False, timeout=10) as client:
        for alias in ('primary', 'backup'):
            response = client.post('/v1/endpoints', json={'alias': alias})
            response.raise_for_status()
            print('register', response.status_code, response.json())
        headers = {'Idempotency-Key': 'phase1-demo', 'Content-Type': 'application/json'}
        raw = b'{ "type": "demo", "number": 1 }\n'
        first = client.post('/v1/events', headers=headers, content=raw)
        second = client.post('/v1/events', headers=headers, content=raw)
        assert first.status_code == second.status_code == 202, (first.text, second.text)
        assert first.json() == second.json()
        print('identical 202 receipts:', first.json())
        response = client.get('/v1/events/' + first.json()['event_id'])
        response.raise_for_status()
        print('event status:', response.json())
        with psycopg.connect(os.environ['DATABASE_URL'], row_factory=dict_row) as conn:
            rows = conn.execute('''
                SELECT d.id, d.state, d.generation, d.run, e.alias
                FROM deliveries d JOIN endpoints e ON e.id = d.endpoint_id
                WHERE d.event_id = %s ORDER BY e.alias
            ''', (first.json()['event_id'],)).fetchall()
            assert len(rows) == 2
            print('persisted deliveries:', rows)
            event = conn.execute('SELECT raw_payload FROM events WHERE id = %s',
                                 (first.json()['event_id'],)).fetchone()
            assert event['raw_payload'] == raw
    print('Demo passed: one event, two deliveries, exact bytes, stable receipt.')


if __name__ == '__main__':
    main()
