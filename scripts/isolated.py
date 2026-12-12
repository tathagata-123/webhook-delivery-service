"""Private databases for the Compose test server and experiment lab."""
import os
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from app.settings import load_settings
from scripts import bootstrap, init_receiver


@dataclass(repr=False)
class Databases:
    sender: str
    receiver: str
    sender_runtime: str
    receiver_runtime: str


@contextmanager
def disposable_databases():
    url = os.environ['TEST_DATABASE_URL']
    params = conninfo_to_dict(url)
    if (params.get('dbname') != 'webhook_test' or params.get('user') != 'tester'
            or params.get('host') not in ('test-db', 'db') or params.get('port') != '5432'
            or params.keys() != {'host', 'port', 'user', 'password', 'dbname'}):
        raise RuntimeError('Use only the isolated Compose webhook_test admin')
    sender, receiver = ('webhook_test_' + uuid4().hex for _ in range(2))
    with psycopg.connect(url, autocommit=True, connect_timeout=3) as admin, ExitStack() as cleanup:
        for name in (sender, receiver):
            db = sql.Identifier(name)
            admin.execute(sql.SQL('CREATE DATABASE {}').format(db))
            cleanup.callback(admin.execute, sql.SQL('DROP DATABASE {}').format(db))
            admin.execute(sql.SQL('REVOKE ALL ON DATABASE {} FROM PUBLIC').format(db))
        sender_url = make_conninfo(url, dbname=sender)
        bootstrap.main(load_settings(sender_url))
        runtime = init_receiver.provision(sender_url, receiver)
        yield Databases(sender_url, make_conninfo(url, dbname=receiver), *runtime)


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
