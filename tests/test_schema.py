from uuid import uuid4

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from tests.helpers import create, send


def test_durable_postgres_and_transaction_settings(service):
    with service.app.state.pool.connection() as conn:
        with conn.transaction():
            assert conn.execute('SHOW transaction_isolation').fetchone()['transaction_isolation'] == 'read committed'
            assert conn.execute('SHOW timezone').fetchone()['TimeZone'] == 'UTC'
    for setting in ('fsync', 'synchronous_commit', 'full_page_writes'):
        assert service.conn.execute('SHOW ' + setting).fetchone()[setting] == 'on'
    assert 170000 <= int(service.conn.execute('SHOW server_version_num').fetchone()['server_version_num']) < 180000


def test_tenant_composite_foreign_keys(service):
    alpha = create(service).json()['endpoint_id']
    beta = create(service, tenant='beta').json()['endpoint_id']
    event = send(service).json()['event_id']
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        service.conn.execute("INSERT INTO subscriptions VALUES (%s, %s, '*')", (service.beta, alpha))
    for tenant, endpoint in [(service.alpha, beta), (service.beta, beta)]:
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            service.conn.execute('''
                INSERT INTO deliveries (id, tenant_id, event_id, endpoint_id, available_at, deadline)
                VALUES (%s, %s, %s, %s, now(), now() + interval '1 day')
            ''', (uuid4(), tenant, event, endpoint))


def test_state_and_subscription_constraints(service, conn):
    endpoint = create(service).json()['endpoint_id']
    send(service)
    for assignment in ("state = 'leased'", "state = 'dead'", "state = 'leased', lease_until = now()",
                       "deadline = available_at - interval '1 second'"):
        with pytest.raises(psycopg.errors.CheckViolation):
            conn.execute('UPDATE deliveries SET ' + assignment)
    for value, error in [('*', psycopg.errors.UniqueViolation), ('a.b', psycopg.errors.CheckViolation)]:
        with pytest.raises(error):
            conn.execute('INSERT INTO subscriptions VALUES (%s, %s, %s)', (service.alpha, endpoint, value))


def test_runtime_isolation_and_append_only_grants(service, databases):
    create(service)
    assert send(service).status_code == 202
    with service.app.state.pool.connection() as sender, psycopg.connect(databases.receiver_runtime, autocommit=True) as receiver:
        assert sender.info.user == 'sender_runtime' and receiver.info.user == 'receiver_runtime'
        for url, other in [(databases.sender_runtime, receiver), (databases.receiver_runtime, sender)]:
            with pytest.raises(psycopg.OperationalError, match='permission denied for database'):
                psycopg.connect(make_conninfo(url, dbname=other.info.dbname))
        for table in ('events', 'endpoints', 'subscriptions'):
            assert sender.execute('SELECT 1 FROM ' + table).fetchone()
            for statement in (f'UPDATE {table} SET tenant_id = tenant_id', f'DELETE FROM {table}'):
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    sender.execute(statement)
        for conn, statement in [(sender, 'SET ROLE receiver_runtime'), (sender, 'UPDATE tenants SET backlog_cap = 1'),
                                (receiver, 'DELETE FROM inbox'), (receiver, 'UPDATE faults SET released = true')]:
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(statement)
