"""Small shared inputs and observations. All publications go through the API."""
import json
from concurrent.futures import Future
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

from fastapi.testclient import TestClient

from app.api import create_app

RAW = b'{ "type": "order_created", "n": 1 }\n'


class Fixture(SimpleNamespace):
    # Keep tokens and connection strings out of pytest argument dumps.
    __repr__ = object.__repr__


@contextmanager
def open_service(settings, conn):
    tokens = json.loads(Path('.local/tokens.json').read_text())
    with TestClient(create_app(settings)) as client:
        yield Fixture(client=client, app=client.app, settings=settings, conn=conn, tokens=tokens,
                      alpha=settings.tenants[0]['id'], beta=settings.tenants[1]['id'])


def headers(service, tenant='alpha', key='one'):
    return {'Authorization': 'Bearer ' + service.tokens[tenant],
            'Content-Type': 'application/json', 'Idempotency-Key': key}


def create(service, slug='primary', tenant='alpha', event_types=('*',)):
    url = f'http://receiver:9000/hooks/{getattr(service, tenant)}/{slug}'
    return service.client.post('/v1/endpoints', headers=headers(service, tenant),
                               json={'url': url, 'event_types': event_types})


def send(service, key='one', raw=RAW, tenant='alpha'):
    return service.client.post('/v1/events', headers=headers(service, tenant, key), content=raw)


def bucket(service):
    return service.conn.execute('SELECT token_balance, last_refill FROM tenants WHERE id = %s',
                                (service.alpha,)).fetchone()


def counts(service):
    return service.conn.execute('''
        SELECT (SELECT count(*) FROM events) AS events,
               (SELECT count(*) FROM deliveries) AS deliveries,
               (SELECT count(*) FROM attempts) AS attempts
    ''').fetchone()


def accept(service, key='one', tenant='alpha'):
    if not service.conn.execute('SELECT 1 FROM endpoints WHERE tenant_id = %s', (getattr(service, tenant),)).fetchone():
        assert create(service, tenant=tenant).status_code == 201
    response = send(service, key=key, tenant=tenant)
    assert response.status_code == 202
    return response.json()['deliveries'][0]['delivery_id']


def delivery(service, delivery_id):
    return service.conn.execute('SELECT * FROM deliveries WHERE id = %s', (delivery_id,)).fetchone()


def expire(service, delivery_id):
    service.conn.execute('UPDATE deliveries SET lease_until = clock_timestamp() WHERE id = %s', (delivery_id,))


class Clock:
    now = 100.0

    def __call__(self):
        return self.now


class HeldExecutor:
    def submit(self, fn, claim):
        return Future()
