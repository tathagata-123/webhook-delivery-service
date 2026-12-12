"""Idempotent additive provisioning using the retained local administrator credential."""
import os
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo


ROLES = {'sender_runtime': 'SENDER_RUNTIME_PASSWORD', 'receiver_runtime': 'RECEIVER_PASSWORD'}


def main():
    admin_url = os.environ['ADMIN_DATABASE_URL']
    receiver_database = os.environ.get('RECEIVER_DATABASE', 'receiver')
    sender_role, receiver_role = ROLES
    with psycopg.connect(admin_url, autocommit=True) as admin:
        sender_database = admin.info.dbname
        for role, variable in ROLES.items():
            row = admin.execute('''
                SELECT rolsuper, rolcreaterole, rolcreatedb, rolreplication, rolbypassrls,
                       (SELECT count(*) FROM pg_auth_members WHERE member = r.oid)
                FROM pg_roles r WHERE rolname = %s
            ''', (role,)).fetchone()
            if row is None:
                # PostgreSQL role DDL cannot bind a password parameter; Literal quotes it safely.
                admin.execute(sql.SQL('CREATE ROLE {} LOGIN PASSWORD {}').format(
                    sql.Identifier(role), sql.Literal(os.environ[variable])))
            elif any(row):
                raise SystemExit('Refusing an existing privileged runtime role: ' + role)
        # Only runtime DML is granted; sender cannot create extensions or assume receiver roles.
        admin.execute('REVOKE CREATE ON SCHEMA public FROM PUBLIC')
        admin.execute(sql.SQL('GRANT CONNECT ON DATABASE {} TO {}').format(
            sql.Identifier(sender_database), sql.Identifier(sender_role)))
        admin.execute(sql.SQL('GRANT USAGE ON SCHEMA public TO {}').format(sql.Identifier(sender_role)))
        runtime = sql.Identifier(sender_role)
        admin.execute(sql.SQL('REVOKE UPDATE, DELETE ON endpoints, subscriptions, events FROM {}').format(runtime))
        admin.execute(sql.SQL('GRANT SELECT, INSERT ON endpoints, subscriptions, events TO {}').format(runtime))
        admin.execute(sql.SQL('GRANT SELECT, UPDATE ON admission_guard TO {}').format(runtime))
        admin.execute(sql.SQL('GRANT SELECT, UPDATE (token_balance, last_refill) ON tenants TO {}').format(runtime))
        admin.execute(sql.SQL('GRANT SELECT, INSERT, UPDATE ON deliveries, attempts TO {}').format(runtime))
        exists = admin.execute('SELECT 1 FROM pg_database WHERE datname = %s', (receiver_database,)).fetchone()
        if not exists:
            admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(receiver_database)))
        admin.execute(sql.SQL('REVOKE ALL ON DATABASE {} FROM PUBLIC').format(sql.Identifier(receiver_database)))
        admin.execute(sql.SQL('GRANT CONNECT ON DATABASE {} TO {}').format(
            sql.Identifier(receiver_database), sql.Identifier(receiver_role)))
    receiver_url = make_conninfo(admin_url, dbname=receiver_database)
    with psycopg.connect(receiver_url, autocommit=True) as conn:
        with conn.transaction():
            conn.execute('REVOKE ALL ON SCHEMA public FROM PUBLIC')
            tables = {r[0] for r in conn.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")}
            if not tables:
                conn.execute(Path('sql/receiver.sql').read_text())
            elif tables != {'inbox', 'business', 'arrivals', 'faults'}:
                raise SystemExit('Refusing an unrelated receiver database')
            runtime = sql.Identifier(receiver_role)
            conn.execute(sql.SQL('GRANT USAGE ON SCHEMA public TO {}').format(runtime))
            conn.execute(sql.SQL('GRANT SELECT, INSERT ON inbox TO {}').format(runtime))
            conn.execute(sql.SQL('GRANT SELECT, INSERT, UPDATE ON business, arrivals TO {}').format(runtime))
            conn.execute(sql.SQL('GRANT SELECT, UPDATE (gate_once, gate_entered, commit_delay) ON faults TO {}').format(runtime))
    # Verify existing passwords instead of silently rotating them on a repeated run.
    for role, variable in ROLES.items():
        database = sender_database if role == sender_role else receiver_database
        with psycopg.connect(make_conninfo(admin_url, user=role, password=os.environ[variable], dbname=database)) as conn:
            conn.execute('SELECT 1')
    print('Receiver initialized; sender and receiver runtime roles verified.')


if __name__ == '__main__':
    main()
