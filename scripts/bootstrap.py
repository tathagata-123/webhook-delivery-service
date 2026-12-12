"""Create schema and fixed tenant roster only in an empty database; never reset."""
from pathlib import Path

import psycopg

from app.settings import load_settings


def insert_tenants(conn, tenants):
    for tenant in tenants:
        conn.execute('''
            INSERT INTO tenants (id, name, token_balance, last_refill, token_rate,
                                 token_burst, backlog_cap, endpoint_cap)
            VALUES (%s, %s, %s, clock_timestamp(), %s, %s, %s, %s)
        ''', (tenant['id'], tenant['name'], tenant['token_burst'], tenant['token_rate'],
              tenant['token_burst'], tenant['backlog_cap'], tenant['endpoint_cap']))


def bootstrap(settings):
    with psycopg.connect(settings.database_url, autocommit=True) as conn:
        with conn.transaction():
            exists = conn.execute("SELECT to_regclass('public.admission_guard')").fetchone()[0]
            if exists is not None:
                raise SystemExit('Database already bootstrapped; left unchanged.')
            occupied = conn.execute("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'").fetchone()[0]
            if occupied:
                raise SystemExit('Refusing to bootstrap a nonempty database.')
            conn.execute(Path('sql/sender.sql').read_text())
            insert_tenants(conn, settings.tenants)
    print('Schema and tenants committed. No endpoints activated yet.')


if __name__ == '__main__':
    bootstrap(load_settings())
