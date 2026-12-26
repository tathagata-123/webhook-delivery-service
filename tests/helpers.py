"""Small shared inputs and observations. All publications go through the API."""
import json
from concurrent.futures import Future
from contextlib import contextmanager
from pathlib import Path
from time import monotonic, sleep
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


def checked_backlog(conn):
    # Both counters and all ready/leased rows must be from the same snapshot.
    rows = conn.execute('''
        SELECT t.name, t.outstanding, count(d.id) AS actual, g.outstanding AS global_count
        FROM tenants t CROSS JOIN admission_guard g
        LEFT JOIN deliveries d ON d.tenant_id = t.id AND d.state IN ('ready', 'leased')
        WHERE g.singleton GROUP BY t.id, g.singleton
    ''').fetchall()
    assert rows and all(r['outstanding'] == r['actual'] for r in rows), rows
    total = sum(r['actual'] for r in rows)
    assert rows[0]['global_count'] == total
    return total


def wait_for_locks(conn, count, *, after_xid=None):
    """Observe real waiting transactions from a separate autocommit session."""
    end = monotonic() + 2
    while monotonic() < end:
        rows = conn.execute('''
            SELECT pid, backend_xid::text AS xid, pg_blocking_pids(pid) AS blockers
            FROM pg_stat_activity WHERE datname = current_database() AND usename = 'sender_runtime'
              AND wait_event_type = 'Lock'
        ''').fetchall()
        if (len(rows) == count and all(r['blockers'] for r in rows)
                and (after_xid is None or all(r['xid'] and r['xid'] != after_xid for r in rows))):
            return rows
        sleep(0.005)
    raise AssertionError(f'Expected {count} waiting transactions, saw {rows}')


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


class CandidateLog:
    """Observe real candidate statements, including the ones returning no row."""
    def __init__(self, conn):
        self.conn = conn
        self.transaction = conn.transaction
        self.queries = []

    def execute(self, sql, params=None):
        cursor = self.conn.execute(sql, params)
        if 'SELECT d.id' in sql and 'LIMIT 1' in sql:
            self.queries.append((sql, params.copy(), cursor.rowcount))
        return cursor
