"""Selective fan-out through the in-process HTTP API and an isolated PostgreSQL DB."""
import hashlib
import json
import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import psycopg
from fastapi.testclient import TestClient
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.rows import dict_row

from app.api import create_app
from app.settings import load_settings


def demonstrate(client, conn):
    subscriptions = {'primary': ['order.created', 'payment.completed'],
                     'backup': ['order.created', 'order.cancelled'], 'audit': ['*']}
    for alias, event_types in subscriptions.items():
        response = client.post('/v1/endpoints', json={'alias': alias, 'event_types': event_types})
        assert response.status_code == 201, response.text
        print('register:', response.json(), event_types)
    scenarios = {'order.created': ['audit', 'backup', 'primary'],
                 'payment.completed': ['audit', 'primary'],
                 'order.cancelled': ['audit', 'backup'], 'customer.updated': ['audit']}
    for event_type, aliases in scenarios.items():
        raw = ('{ "type": "' + event_type + '", "order_id": 101 }\n').encode()
        headers = {'Content-Type': 'application/json', 'Idempotency-Key': event_type}
        first = client.post('/v1/events', headers=headers, content=raw)
        duplicate = client.post('/v1/events', headers=headers, content=raw)
        assert first.status_code == duplicate.status_code == 202, (first.text, duplicate.text)
        receipt = first.json()
        assert duplicate.json() == receipt
        assert [d['alias'] for d in receipt['deliveries']] == aliases
        print(event_type, 'receipt (duplicate identical):', json.dumps(receipt))
        rows = conn.execute('''
            SELECT d.id AS delivery_id, d.endpoint_id, e.alias
            FROM deliveries d JOIN endpoints e ON e.id = d.endpoint_id
            WHERE d.event_id = %s ORDER BY e.alias, e.id
        ''', (receipt['event_id'],)).fetchall()
        assert json.loads(json.dumps(rows, default=str)) == receipt['deliveries']
        stored = conn.execute('SELECT raw_payload, payload_hash FROM events WHERE id = %s',
                              (receipt['event_id'],)).fetchone()
        assert stored['raw_payload'] == raw and stored['payload_hash'] == hashlib.sha256(raw).digest()
        print('PostgreSQL delivery rows:', json.dumps(rows, default=str))
    assert conn.execute('SELECT count(*) AS n FROM events').fetchone()['n'] == 4
    assert conn.execute('SELECT count(*) AS n FROM deliveries').fetchone()['n'] == 8
    print('Demo passed: four events, eight matching deliveries, exact bytes, stable duplicate receipts.')


def main():
    # Reuse local credentials/bindings and the test server; never alter installed registrations.
    admin_url = os.environ['TEST_DATABASE_URL']
    if conninfo_to_dict(admin_url).get('dbname') != 'webhook_test':
        raise SystemExit('Use the isolated Compose test-db (webhook_test).')
    name = 'webhook_subscription_demo_' + uuid4().hex
    with psycopg.connect(admin_url, autocommit=True) as admin:
        admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)))
    try:
        url = make_conninfo(admin_url, dbname=name)
        subprocess.run([sys.executable, '-m', 'scripts.bootstrap'], check=True,
                       env={**os.environ, 'DATABASE_URL': url})
        settings = replace(load_settings(), database_url=url)
        secrets = json.loads(Path('.local/secrets.json').read_text())
        with TestClient(create_app(settings), headers={
                'Authorization': 'Bearer ' + secrets['alpha_token']}) as client:
            with psycopg.connect(url, autocommit=True, row_factory=dict_row) as conn:
                demonstrate(client, conn)
    finally:
        with psycopg.connect(admin_url, autocommit=True) as admin:
            admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(name)))


if __name__ == '__main__':
    main()
