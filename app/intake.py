"""Admission is serialized by one guard; no network calls occur in a transaction."""
import hashlib
import math
from datetime import timedelta
from uuid import uuid4

from fastapi import HTTPException

from app.queue_store import receipt


def reject(status, reason, retry_after=None):
    headers = None
    if retry_after is not None:
        headers = {'Retry-After': str(retry_after)}
    raise HTTPException(status, detail={'reason': reason}, headers=headers)


def register_endpoint(pool, settings, tenant_id, alias):
    binding = None
    for candidate in settings.bindings:
        if candidate.tenant_id == tenant_id and candidate.alias == alias:
            binding = candidate
            break
    if binding is None:
        reject(422, 'unknown_alias')
    with pool.connection() as conn:
        with conn.transaction():
            conn.execute('SELECT singleton FROM admission_guard FOR UPDATE').fetchone()
            existing = conn.execute('SELECT * FROM endpoints WHERE tenant_id = %s AND alias = %s',
                                    (tenant_id, alias)).fetchone()
            if existing is not None:
                if (existing['id'], existing['receiver_url'], existing['secret_ref']) != (binding.id, binding.url, binding.secret_ref):
                    reject(409, 'immutable_binding_mismatch')
                return {'endpoint_id': existing['id'], 'alias': alias}, 200
            cap = conn.execute('SELECT endpoint_cap FROM tenants WHERE id = %s',
                               (tenant_id,)).fetchone()['endpoint_cap']
            used = conn.execute('SELECT count(*) AS n FROM endpoints WHERE tenant_id = %s',
                                (tenant_id,)).fetchone()['n']
            if used >= cap:
                reject(429, 'endpoint_cap', 1)
            conn.execute('''
                INSERT INTO endpoints (id, tenant_id, alias, receiver_url, secret_ref)
                VALUES (%s, %s, %s, %s, %s)
            ''', (binding.id, tenant_id, alias, binding.url, binding.secret_ref))
    return {'endpoint_id': binding.id, 'alias': alias}, 201


def publish(pool, settings, tenant_id, key, raw):
    with pool.connection() as conn:
        with conn.transaction():
            # Separate statement: at READ COMMITTED the next query sees the prior holder's commit.
            conn.execute('SELECT singleton FROM admission_guard FOR UPDATE').fetchone()
            event = conn.execute('''
                SELECT * FROM events WHERE tenant_id = %s AND idempotency_key = %s
            ''', (tenant_id, key)).fetchone()
            if event is not None:
                if event['raw_payload'] != raw:
                    reject(409, 'idempotency_conflict')
                return receipt(conn, event)

            endpoints = conn.execute('''
                SELECT id FROM endpoints WHERE tenant_id = %s ORDER BY alias, id
            ''', (tenant_id,)).fetchall()
            fanout = len(endpoints)
            if fanout == 0:
                reject(422, 'no_endpoints')
            tenant = conn.execute('SELECT * FROM tenants WHERE id = %s', (tenant_id,)).fetchone()
            used = conn.execute('''
                SELECT count(*) AS global_used,
                       count(*) FILTER (WHERE tenant_id = %s) AS tenant_used
                FROM deliveries WHERE state IN ('ready', 'leased')
            ''', (tenant_id,)).fetchone()
            if used['tenant_used'] + fanout > tenant['backlog_cap']:
                reject(429, 'tenant_backlog', 1)
            if used['global_used'] + fanout > settings.global_cap:
                reject(503, 'global_backlog', 1)

            # Use DB time after obtaining the guard; a backward clock never creates tokens.
            bucket = conn.execute('''
                SELECT now_at, GREATEST(last_refill, now_at) AS refill_at,
                       LEAST(token_burst, token_balance + token_rate *
                             GREATEST(0, EXTRACT(EPOCH FROM now_at - last_refill))) AS balance
                FROM tenants CROSS JOIN (SELECT clock_timestamp() AS now_at) clock
                WHERE id = %s
            ''', (tenant_id,)).fetchone()
            if bucket['balance'] < 1:
                retry = max(1, math.ceil((1 - bucket['balance']) / tenant['token_rate']))
                reject(429, 'tenant_rate', retry)

            event = {'id': uuid4(), 'tenant_id': tenant_id, 'accepted_at': bucket['now_at']}
            conn.execute('''
                INSERT INTO events (id, tenant_id, idempotency_key, payload_hash, raw_payload, accepted_at)
                VALUES (%s, %s, %s, %s, %s, %s)
            ''', (event['id'], tenant_id, key, hashlib.sha256(raw).digest(), raw, event['accepted_at']))
            for endpoint in endpoints:
                conn.execute('''
                    INSERT INTO deliveries (id, tenant_id, event_id, endpoint_id,
                                            available_at, created_at, deadline)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                ''', (uuid4(), tenant_id, event['id'], endpoint['id'], event['accepted_at'],
                      event['accepted_at'], event['accepted_at'] + timedelta(seconds=settings.delivery_lifetime)))
            conn.execute('UPDATE tenants SET token_balance = %s, last_refill = %s WHERE id = %s',
                         (bucket['balance'] - 1, bucket['refill_at'], tenant_id))
            result = receipt(conn, event)
        # Commit has completed before a new receipt can leave this function.
    return result
