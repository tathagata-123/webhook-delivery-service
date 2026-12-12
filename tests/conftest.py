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
            conn.execute('INSERT INTO admission_guard VALUES (true)')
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
