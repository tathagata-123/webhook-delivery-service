"""Provision one restricted runtime login per service on a private local cluster."""
import os
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo


def restrict(conn, role, password):
    existing = conn.execute('''
        SELECT rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls
            OR EXISTS (SELECT FROM pg_auth_members WHERE member = r.oid)
        FROM pg_roles r WHERE rolname = %s
    ''', (role,)).fetchone()
    name, database = sql.Identifier(role), sql.Identifier(conn.info.dbname)
    if existing is None:
        conn.execute(sql.SQL('CREATE ROLE {} LOGIN PASSWORD {}').format(name, sql.Literal(password)))
    elif existing[0]:
        raise SystemExit('Refusing privileged runtime role ' + role)
    conn.execute(sql.SQL('REVOKE ALL ON DATABASE {} FROM PUBLIC').format(database))
    conn.execute(sql.SQL('GRANT CONNECT ON DATABASE {} TO {}').format(database, name))
    conn.execute('REVOKE ALL ON SCHEMA public FROM PUBLIC')
    conn.execute(sql.SQL('GRANT USAGE ON SCHEMA public TO {}').format(name))


def provision(sender, receiver_name):
    sender_password = os.environ['SENDER_RUNTIME_PASSWORD']
    receiver_password = os.environ['RECEIVER_PASSWORD']
    receiver = make_conninfo(sender, dbname=receiver_name)
    with psycopg.connect(sender, autocommit=True) as conn:
        sender_name = conn.info.dbname
        with conn.transaction():
            if not conn.execute('SELECT singleton FROM admission_guard FOR UPDATE').fetchone():
                raise SystemExit('Missing sender admission guard')
            restrict(conn, 'sender_runtime', sender_password)
            conn.execute('''
                REVOKE UPDATE, DELETE ON endpoints, subscriptions, events FROM sender_runtime;
                GRANT SELECT, INSERT ON endpoints, subscriptions, events TO sender_runtime;
                GRANT SELECT, UPDATE (outstanding) ON admission_guard TO sender_runtime;
                GRANT SELECT, UPDATE (token_balance, last_refill, outstanding) ON tenants TO sender_runtime;
                GRANT SELECT, INSERT, UPDATE ON deliveries, attempts TO sender_runtime
            ''')
        if not conn.execute('SELECT 1 FROM pg_database WHERE datname = %s', (receiver_name,)).fetchone():
            conn.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(receiver_name)))
    with psycopg.connect(receiver) as conn:
        tables = {r[0] for r in conn.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")}
        if not tables:
            conn.execute(Path('sql/receiver.sql').read_text())
        elif tables != {'inbox', 'business', 'arrivals', 'faults'}:
            raise SystemExit('Refusing an unrelated receiver database')
        restrict(conn, 'receiver_runtime', receiver_password)
        conn.execute('''
            GRANT SELECT, INSERT ON inbox TO receiver_runtime;
            GRANT SELECT, INSERT, UPDATE ON business, arrivals TO receiver_runtime;
            GRANT SELECT, UPDATE (gate_once, gate_entered, commit_delay) ON faults TO receiver_runtime
        ''')
    sender_url = make_conninfo(sender, user='sender_runtime', password=sender_password)
    receiver_url = make_conninfo(receiver, user='receiver_runtime', password=receiver_password)
    for url, other in ((sender_url, receiver_name), (receiver_url, sender_name)):
        with psycopg.connect(url) as runtime:
            if runtime.execute("SELECT has_database_privilege(%s, 'CONNECT')", (other,)).fetchone()[0]:
                raise SystemExit('Unexpected cross-database access')
    return sender_url, receiver_url


def main():
    provision(os.environ['ADMIN_DATABASE_URL'], 'receiver')
    print('Sender and receiver runtime roles verified.')


if __name__ == '__main__':
    main()
