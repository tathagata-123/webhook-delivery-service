"""Disposable PostgreSQL fixtures for tests, the demo and the Compose lab."""
import os
from contextlib import contextmanager
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo


@contextmanager
def disposable_database():
    admin_url = os.environ['TEST_DATABASE_URL']
    if conninfo_to_dict(admin_url).get('dbname') != 'webhook_test':
        raise RuntimeError('Use the isolated Compose webhook_test database')
    name = 'webhook_test_' + uuid4().hex
    with psycopg.connect(admin_url, autocommit=True, connect_timeout=3) as admin:
        admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)))
        try:
            yield make_conninfo(admin_url, dbname=name)
        finally:
            admin.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(name)))


def configure_fault(conn, endpoint, *, slow_headers=0, commit_delay=0, gate_once=False,
                    outage_seconds=0, release=False):
    if release:
        conn.execute('UPDATE faults SET released = true WHERE endpoint_id = %s', (endpoint,))
        return
    return conn.execute('''
        INSERT INTO faults (endpoint_id, slow_headers, commit_delay, gate_once, outage_start, outage_end)
        SELECT %s, %s, %s, %s, start_at, start_at + %s * interval '1 second'
        FROM (SELECT clock_timestamp() AS start_at) clock
        RETURNING outage_start, outage_end
    ''', (endpoint, slow_headers, commit_delay, gate_once, outage_seconds)).fetchone()
