from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row

from app.policy import http_outcome
from app.queue_store import claim_one, settle
from scripts import bootstrap
from scripts.isolated import disposable_databases
from tests.helpers import accept, checked_backlog, create, delivery, open_service, send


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
                                (sender, 'UPDATE tenants SET endpoint_cap = 1'),
                                (sender, 'UPDATE tenants SET token_rate = 1'),
                                (sender, 'UPDATE admission_guard SET singleton = true'),
                                (receiver, 'DELETE FROM inbox'), (receiver, 'UPDATE faults SET released = true')]:
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(statement)


@pytest.mark.parametrize('table', ['tenants', 'admission_guard'])
def test_counter_constraints_and_readiness(service, conn, table):
    assert checked_backlog(conn) == 0
    with pytest.raises(psycopg.errors.CheckViolation):
        conn.execute(f'UPDATE {table} SET outstanding = -1')
    with pytest.raises(psycopg.errors.NotNullViolation):
        conn.execute(f'UPDATE {table} SET outstanding = NULL')
    conn.execute(f'ALTER TABLE {table} RENAME outstanding TO saved')
    try:
        response = service.client.get('/readyz')
        assert response.status_code == 503 and response.json()['detail'] == 'schema_unavailable'
    finally:
        conn.execute(f'ALTER TABLE {table} RENAME saved TO outstanding')
    assert service.client.get('/readyz').status_code == 200


def test_offline_v3_upgrade(settings):
    # Use a separate disposable database so a failed schema change cannot affect other tests.
    with disposable_databases() as db, psycopg.connect(db.sender, autocommit=True, row_factory=dict_row) as conn:
        settings = replace(settings, database_url=db.sender_runtime, retry_base=60, retry_cap=60)
        with open_service(settings, conn) as service:
            for status in (204, 400, 503):
                accept(service, key=str(status))
                assert settle(conn, claim_one(conn, settings), http_outcome(status), settings, lambda lo, hi: hi)
            accept(service, tenant='beta')
            live = claim_one(conn, settings)
            ready = accept(service, key='ready')
            receipt = send(service, key='ready').json()

        # Reproduce the V3 columns and grants with an idle tenant and existing history.
        bootstrap.insert_tenants(conn, [dict(settings.tenants[0], name='idle', id=str(uuid4()))])
        conn.execute('''
            ALTER TABLE tenants DROP COLUMN outstanding;
            ALTER TABLE admission_guard DROP COLUMN outstanding;
            GRANT UPDATE ON admission_guard TO sender_runtime
        ''')
        with pytest.raises(SystemExit, match='nonempty'):
            bootstrap.main(replace(settings, database_url=db.sender))
        history = ['SELECT * FROM events ORDER BY id', 'SELECT * FROM deliveries ORDER BY id',
                   'SELECT * FROM attempts ORDER BY delivery_id',
                   'SELECT id, token_balance, last_refill FROM tenants ORDER BY id']
        before = [conn.execute(query).fetchall() for query in history]
        upgrade = Path('sql/upgrade_v4.sql').read_text()
        # A missing singleton must abort the backfill, including both ALTERs.
        conn.execute('DELETE FROM admission_guard')
        with pytest.raises(psycopg.errors.RaiseException, match='verification failed'):
            conn.execute(upgrade)
        conn.rollback()
        conn.execute('INSERT INTO admission_guard (singleton) VALUES (true)')
        conn.execute(upgrade)
        assert [conn.execute(query).fetchall() for query in history] == before
        assert checked_backlog(conn) == 3
        assert conn.execute('SELECT name, outstanding FROM tenants ORDER BY name').fetchall() == [
            {'name': 'alpha', 'outstanding': 2}, {'name': 'beta', 'outstanding': 1},
            {'name': 'idle', 'outstanding': 0}]
        with open_service(settings, conn) as upgraded:
            assert upgraded.client.get('/readyz').status_code == 200
            assert send(upgraded, key='ready').json() == receipt
            assert receipt['deliveries'][0]['delivery_id'] == ready
            with upgraded.app.state.pool.connection() as runtime:
                assert settle(runtime, live, http_outcome(204), settings)
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    runtime.execute('UPDATE tenants SET token_burst = 1')
            assert checked_backlog(conn) == 2
            assert send(upgraded, key='new').status_code == 202
            assert checked_backlog(conn) == 3


def test_existing_v5_can_install_sweep_indexes_twice(service, conn):
    target = accept(service)
    conn.execute('DROP INDEX ready_deadline, ready_budget')
    upgrade = Path('sql/upgrade_v5_indexes.sql').read_text()
    conn.execute(upgrade)
    conn.execute(upgrade)
    indexes = conn.execute("""
        SELECT indexname FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'deliveries'
    """).fetchall()
    assert {'ready_deadline', 'ready_budget'} <= {i['indexname'] for i in indexes}
    assert delivery(service, target)['state'] == 'ready' and checked_backlog(conn) == 1
