"""A disposable database per pytest run, never a reset of a user's database."""
import json
import os
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.rows import dict_row

from app.api import create_app
from app.settings import load_settings


@pytest.fixture(scope='session')
def database_url():
    admin_url = os.environ.get('TEST_DATABASE_URL')
    if not admin_url:
        pytest.fail('TEST_DATABASE_URL is required; use the isolated Compose test-db')
    params = conninfo_to_dict(admin_url)
    if params.get('dbname') != 'webhook_test':
        pytest.fail('Test admin connection must target the dedicated webhook_test database')
    name = 'webhook_test_' + uuid4().hex
    with psycopg.connect(admin_url, autocommit=True) as admin:
        admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)))
    url = make_conninfo(admin_url, dbname=name)
    try:
        with psycopg.connect(url, autocommit=True) as conn:
            with conn.transaction():
                conn.execute(Path('sql/sender.sql').read_text())
        yield url
    finally:
        # Only this run's randomly named database is dropped, after all pools close.
        with psycopg.connect(admin_url, autocommit=True) as admin:
            admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(name)))


@pytest.fixture
def settings(database_url):
    base = load_settings()
    # Keep Phase 1 assertions independent of fresh-install starting quotas.
    tenants = tuple({**t, 'token_burst': 10, 'token_rate': 2, 'backlog_cap': 100} for t in base.tenants)
    return replace(base, tenants=tenants, database_url=database_url, pool_size=4,
                   pool_timeout=0.15, lock_timeout_ms=200)


@pytest.fixture
def conn(database_url, settings):
    with psycopg.connect(database_url, autocommit=True, row_factory=dict_row) as conn:
        with conn.transaction():
            conn.execute('TRUNCATE replays, attempts, deliveries, events, subscriptions, endpoints, tenants, admission_guard')
            conn.execute('INSERT INTO admission_guard VALUES (true)')
            for tenant in settings.tenants:
                conn.execute('''
                    INSERT INTO tenants (id, name, token_balance, last_refill, token_rate,
                                         token_burst, backlog_cap, endpoint_cap)
                    VALUES (%s, %s, %s, clock_timestamp(), %s, %s, %s, %s)
                ''', (tenant['id'], tenant['name'], tenant['token_burst'], tenant['token_rate'],
                      tenant['token_burst'], tenant['backlog_cap'], tenant['endpoint_cap']))
        yield conn


@pytest.fixture
def service(settings, conn):
    secrets = json.loads(Path('.local/secrets.json').read_text())
    app = create_app(settings)
    with TestClient(app) as client:
        yield SimpleNamespace(client=client, app=app, settings=settings, conn=conn, secrets=secrets,
                              alpha=settings.tenants[0]['id'], beta=settings.tenants[1]['id'])


@pytest.fixture
def anyio_backend():
    return 'asyncio'
