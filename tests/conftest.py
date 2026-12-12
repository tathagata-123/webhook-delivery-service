"""A disposable database per pytest run, never a reset of a user's database."""
import json
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.rows import dict_row

from app.api import create_app
from app.settings import load_settings
from scripts.bootstrap import insert_tenants
from scripts.isolated import disposable_database


@pytest.fixture(scope='session')
def database_url():
    with disposable_database() as url:
        with psycopg.connect(url) as conn:
            conn.execute(Path('sql/sender.sql').read_text())
        yield url


@pytest.fixture
def settings(database_url):
    base = load_settings()
    # Keep admission assertions independent of fresh-install quotas.
    tenants = tuple({**t, 'token_burst': 10, 'token_rate': 2, 'backlog_cap': 100} for t in base.tenants)
    return replace(base, tenants=tenants, database_url=database_url, pool_size=4,
                   pool_timeout=0.15, lock_timeout_ms=200)


@pytest.fixture
def conn(database_url, settings):
    with psycopg.connect(database_url, autocommit=True, row_factory=dict_row) as conn:
        with conn.transaction():
            conn.execute('TRUNCATE attempts, deliveries, events, subscriptions, endpoints, tenants, admission_guard')
            conn.execute('INSERT INTO admission_guard VALUES (true)')
            insert_tenants(conn, settings.tenants)
        yield conn


@pytest.fixture
def service(settings, conn):
    tokens = json.loads(Path('.local/tokens.json').read_text())
    app = create_app(settings)
    with TestClient(app) as client:
        yield SimpleNamespace(client=client, app=app, settings=settings, conn=conn, tokens=tokens,
                              alpha=settings.tenants[0]['id'], beta=settings.tenants[1]['id'])


@pytest.fixture
def anyio_backend():
    return 'asyncio'
