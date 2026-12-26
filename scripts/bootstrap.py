"""Create schema and fixed tenant roster only in an empty database; never reset."""
from pathlib import Path

import psycopg

from app.settings import load_settings


def insert_tenants(conn, tenants):
    with conn.cursor() as cursor:
        cursor.executemany('''
            INSERT INTO tenants (id, name, token_balance, last_refill, token_rate, token_burst, backlog_cap, endpoint_cap)
            VALUES (%(id)s, %(name)s, %(token_burst)s, clock_timestamp(), %(token_rate)s,
                    %(token_burst)s, %(backlog_cap)s, %(endpoint_cap)s)
        ''', tenants)


def main(settings):
    with psycopg.connect(settings.database_url) as conn:
        if conn.execute("""
            SELECT 1 FROM pg_depend d JOIN pg_namespace n ON n.oid = d.refobjid
            WHERE d.refclassid = 'pg_namespace'::regclass AND n.nspname !~ '^pg_'
              AND n.nspname <> 'information_schema'
            LIMIT 1
        """).fetchone():
            raise SystemExit('Refusing to bootstrap a nonempty database.')
        conn.execute(Path('sql/sender.sql').read_text())
        insert_tenants(conn, settings.tenants)


if __name__ == '__main__':
    main(load_settings())
