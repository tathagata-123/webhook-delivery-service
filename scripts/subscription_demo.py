"""Selective fan-out through the in-process HTTP API and an isolated PostgreSQL DB."""
import json
from dataclasses import replace
from pathlib import Path

import psycopg
from fastapi.testclient import TestClient
from psycopg.rows import dict_row

from app.api import create_app
from app.settings import load_settings
from scripts.bootstrap import bootstrap
from scripts.isolated import disposable_database


def demonstrate(client, conn, tenant_id):
    subscriptions = {'primary': ['order_created', 'payment_completed'],
                     'backup': ['order_created', 'order_cancelled'], 'audit': ['*']}
    endpoints = {}
    for slug, event_types in subscriptions.items():
        url = f'http://receiver:9000/hooks/{tenant_id}/{slug}'
        response = client.post('/v1/endpoints', json={'url': url, 'event_types': event_types})
        assert response.status_code == 201, response.text
        endpoints[slug] = response.json()['endpoint_id']
    scenarios = {'order_created': ['audit', 'backup', 'primary'],
                 'payment_completed': ['audit', 'primary'],
                 'order_cancelled': ['audit', 'backup'], 'customer_updated': ['audit']}
    for event_type, slugs in scenarios.items():
        raw = ('{ "type": "' + event_type + '", "order_id": 101 }\n').encode()
        headers = {'Content-Type': 'application/json', 'Idempotency-Key': event_type}
        first = client.post('/v1/events', headers=headers, content=raw)
        duplicate = client.post('/v1/events', headers=headers, content=raw)
        assert first.status_code == duplicate.status_code == 202, (first.text, duplicate.text)
        receipt = first.json()
        assert duplicate.json() == receipt
        assert [d['endpoint_id'] for d in receipt['deliveries']] == sorted(endpoints[s] for s in slugs)
        print(event_type, 'receipt (duplicate identical):', json.dumps(receipt))
        rows = conn.execute('''
            SELECT id AS delivery_id, endpoint_id FROM deliveries
            WHERE event_id = %s ORDER BY endpoint_id
        ''', (receipt['event_id'],)).fetchall()
        assert json.loads(json.dumps(rows, default=str)) == receipt['deliveries']
        stored = conn.execute('SELECT raw_payload FROM events WHERE id = %s',
                              (receipt['event_id'],)).fetchone()
        assert stored['raw_payload'] == raw
        print('PostgreSQL delivery rows:', json.dumps(rows, default=str))
    assert conn.execute('SELECT count(*) AS n FROM events').fetchone()['n'] == 4
    assert conn.execute('SELECT count(*) AS n FROM deliveries').fetchone()['n'] == 8
    print('Demo passed: four events, eight matching deliveries, exact bytes, stable duplicate receipts.')


def main():
    with disposable_database() as url:
        settings = replace(load_settings(), database_url=url)
        bootstrap(settings)
        tokens = json.loads(Path('.local/tokens.json').read_text())
        with TestClient(create_app(settings), headers={'Authorization': 'Bearer ' + tokens['alpha']}) as client:
            with psycopg.connect(url, autocommit=True, row_factory=dict_row) as conn:
                demonstrate(client, conn, settings.tenants[0]['id'])


if __name__ == '__main__':
    main()
