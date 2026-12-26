"""Only admin connections to databases created by this session may reset fixtures."""
from dataclasses import replace

import psycopg
import pytest
from psycopg.rows import dict_row

from app.settings import load_settings
from scripts.bootstrap import insert_tenants
from scripts.isolated import disposable_databases
from tests.helpers import open_service


@pytest.fixture(scope='session')
def databases():
    with disposable_databases() as pair:
        yield pair


@pytest.fixture
def settings(databases):
    base = load_settings(databases.sender_runtime)
    tenants = tuple({**t, 'token_burst': 10, 'token_rate': 2, 'backlog_cap': 100} for t in base.tenants)
    return replace(base, tenants=tenants, pool_timeout=0.15, lock_timeout_ms=200)


@pytest.fixture
def conn(databases, settings):
    with psycopg.connect(databases.sender, autocommit=True, row_factory=dict_row) as conn:
        with conn.transaction():
            conn.execute('TRUNCATE attempts, deliveries, events, subscriptions, endpoints, tenants, admission_guard')
            conn.execute('INSERT INTO admission_guard (singleton) VALUES (true)')
            insert_tenants(conn, settings.tenants)
        yield conn


@pytest.fixture
def service(settings, conn):
    with open_service(settings, conn) as service:
        yield service


@pytest.fixture(params=['fifo', 'fair'])
def policy(request):
    return request.param


@pytest.fixture
def anyio_backend():
    return 'asyncio'


@pytest.fixture
def wall_clock(conn):
    # Freeze only the selected session at exact lease and deadline boundaries.
    conn.execute('''
        CREATE FUNCTION public.clock_timestamp() RETURNS timestamptz LANGUAGE sql AS $$
            SELECT COALESCE(current_setting('test.wall_clock', true)::timestamptz, pg_catalog.clock_timestamp())
        $$;
        CREATE FUNCTION public.statement_timestamp() RETURNS timestamptz LANGUAGE sql STABLE AS $$
            SELECT COALESCE(current_setting('test.wall_clock', true)::timestamptz, pg_catalog.statement_timestamp())
        $$;
    ''')

    def freeze(t, session=conn):
        session.execute('SET search_path = public, pg_catalog')
        session.execute("SELECT set_config('test.wall_clock', %s, false)", (t.isoformat(),))

    try:
        yield freeze
    finally:
        conn.execute('RESET search_path; DROP FUNCTION public.statement_timestamp(), public.clock_timestamp()')
