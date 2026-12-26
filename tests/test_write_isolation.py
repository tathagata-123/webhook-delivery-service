"""Tenant backpressure before the shared HTTP and database resources."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from time import sleep

import anyio
import httpx
import psycopg
import pytest

from tests.helpers import RAW, bucket, checked_backlog, counts, create, headers, open_service, send, wait_for_locks


def test_blocked_tenant_leaves_an_api_connection_for_beta(conn, settings):
    settings = replace(settings, lock_timeout_ms=500, pool_timeout=0.5)
    with open_service(settings, conn) as api, ThreadPoolExecutor(8) as threads:
        assert create(api).status_code == create(api, tenant='beta').status_code == 201
        with ExitStack() as warmup:
            for _ in range(settings.pool_size):
                warmup.enter_context(api.app.state.pool.connection(timeout=3))
        with psycopg.connect(settings.database_url) as holder:
            holder.execute("SELECT id FROM tenants WHERE name='alpha' FOR UPDATE")
            alpha = [threads.submit(send, api, str(i)) for i in range(8)]
            wait_for_locks(conn, settings.pool_size - 1)
            assert send(api, tenant='beta').status_code == 202
            assert checked_backlog(conn) == 1
            assert not any(f.done() for f in alpha)
        assert all(f.result(timeout=3).status_code == 202 for f in alpha)
        assert checked_backlog(conn) == 9


def test_writer_timeout_does_not_consume_a_pool_slot_or_leak_a_permit(conn, settings):
    settings = replace(settings, pool_size=2, lock_timeout_ms=3000)
    with open_service(settings, conn) as api, ThreadPoolExecutor(1) as threads:
        assert create(api).status_code == 201
        with psycopg.connect(settings.database_url) as holder:
            holder.execute("SELECT id FROM tenants WHERE name='alpha' FOR UPDATE")
            pending = threads.submit(send, api)
            wait_for_locks(conn, 1)
            blocked = create(api, 'backup')
            assert blocked.status_code == 503 and blocked.json()['detail'] == 'tenant_saturated'
            assert blocked.headers['retry-after'] == '1'
            assert create(api, tenant='beta').status_code == 201
        assert pending.result(timeout=3).status_code == 202
        assert create(api, 'backup').status_code == 201


@pytest.mark.anyio
async def test_slow_body_cannot_consume_the_last_slot_for_another_tenant(conn, settings):
    started, resume = anyio.Event(), anyio.Event()

    async def body():
        started.set()
        await resume.wait()
        yield RAW

    async def upload():
        reply = await client.post('/v1/events', headers=headers(api), content=body())
        assert reply.status_code == 202

    with open_service(replace(settings, concurrency=2), conn) as api:
        assert create(api).status_code == create(api, tenant='beta').status_code == 201
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url='http://test') as client:
            async with anyio.create_task_group() as group:
                group.start_soon(upload)
                await started.wait()
                try:
                    blocked = await client.post('/v1/events', headers=headers(api), content=RAW)
                    assert blocked.status_code == 503 and blocked.json()['detail'] == 'tenant_saturated'
                    beta = await client.post('/v1/events', headers=headers(api, 'beta'), content=RAW)
                    assert beta.status_code == 202
                finally:
                    resume.set()
            assert (await client.post('/v1/events', headers=headers(api), content=RAW)).status_code == 202
        assert checked_backlog(conn) == 2


def test_guard_wait_consuming_the_start_horizon_rolls_back_everything(conn, settings):
    settings = replace(settings, delivery_lifetime=1, lock_timeout_ms=3000)
    with open_service(settings, conn) as api, ThreadPoolExecutor(1) as threads:
        assert create(api).status_code == create(api, 'second').status_code == 201
        before = bucket(api)
        with psycopg.connect(settings.database_url) as holder:
            holder.execute('SELECT singleton FROM admission_guard FOR UPDATE')
            pending = threads.submit(send, api)
            wait_for_locks(conn, 1)
            sleep(1.05)
        late = pending.result(timeout=3)
        assert late.status_code == 503 and late.json()['detail'] == 'admission_expired'
        assert late.headers['retry-after'] == '1'
        assert counts(api) == {'events': 0, 'deliveries': 0, 'attempts': 0}
        assert bucket(api) == before and checked_backlog(conn) == 0
        assert send(api).status_code == 202 and checked_backlog(conn) == 2
