"""Serialize endpoint creation and event admission on the same PostgreSQL row."""
import math
import re
from contextlib import contextmanager
from datetime import timedelta

from fastapi import HTTPException

from app.metrics import emit
from app.queue_store import receipt


def reject(status, reason, retry_after=1):
    emit('rejection', reason=reason, status=status)
    headers = {'Retry-After': str(retry_after)} if status in (429, 503) else None
    raise HTTPException(status, reason, headers=headers)


def valid_event_type(value):
    return (isinstance(value, str) and 1 <= len(value) <= 64
            and re.fullmatch(r'[a-z]+(?:_[a-z]+)*', value) is not None)


@contextmanager
def guarded(pool):
    with pool.connection() as conn, conn.transaction():
        # At READ COMMITTED the next statement sees the previous holder's commit.
        if not conn.execute('SELECT singleton FROM admission_guard FOR UPDATE').fetchone():
            reject(503, 'missing_guard')
        yield conn


def create_endpoint(pool, tenant_id, body):
    prefix = f'http://receiver:9000/hooks/{tenant_id}/'
    url = body.get('url')
    if set(body) != {'url', 'event_types'} or not isinstance(url, str):
        reject(422, 'invalid_endpoint')
    match = re.fullmatch(re.escape(prefix) + r'([a-z][a-z0-9_]{0,31})', url)
    if not match:
        reject(422, 'invalid_url')
    destination = prefix + match[1]
    types = body['event_types']
    if types != ['*'] and (not isinstance(types, list) or not 1 <= len(types) <= 16
                          or not all(map(valid_event_type, types)) or len(set(types)) != len(types)):
        reject(422, 'invalid_event_types')

    with guarded(pool) as conn:
        capacity = conn.execute('''
            SELECT t.endpoint_cap, count(e.id) AS used, bool_or(e.receiver_url = %s) AS duplicate
            FROM tenants t LEFT JOIN endpoints e ON e.tenant_id = t.id
            WHERE t.id = %s GROUP BY t.id
        ''', (destination, tenant_id)).fetchone()
        if capacity['duplicate']:
            reject(409, 'duplicate_url')
        if capacity['used'] >= capacity['endpoint_cap']:
            reject(429, 'endpoint_cap')
        endpoint = conn.execute('''
            INSERT INTO endpoints (id, tenant_id, receiver_url)
            VALUES (gen_random_uuid(), %s, %s) RETURNING id AS endpoint_id
        ''', (tenant_id, destination)).fetchone()
        conn.execute('''
            INSERT INTO subscriptions (tenant_id, endpoint_id, event_type)
            SELECT %s, %s, unnest(%s::text[])
        ''', (tenant_id, endpoint['endpoint_id'], types))
    return endpoint


def publish(pool, settings, tenant_id, key, raw, body):
    with guarded(pool) as conn:
        event = conn.execute('''
            SELECT id, tenant_id, accepted_at, raw_payload FROM events
            WHERE tenant_id = %s AND idempotency_key = %s
        ''', (tenant_id, key)).fetchone()
        if event:
            if event['raw_payload'] != raw:
                reject(409, 'idempotency_conflict')
            emit('duplicate_submission', tenant_id=tenant_id, event_id=event['id'])
            return receipt(conn, event)

        event_type = body.get('type')
        if not valid_event_type(event_type):
            reject(422, 'invalid_event_type')
        endpoints = conn.execute('''
            SELECT e.id FROM endpoints e WHERE e.tenant_id = %s AND EXISTS (
                SELECT 1 FROM subscriptions s
                WHERE (s.tenant_id, s.endpoint_id) = (e.tenant_id, e.id)
                  AND s.event_type IN ('*', %s)
            ) ORDER BY e.id
        ''', (tenant_id, event_type)).fetchall()
        if not endpoints:
            reject(422, 'no_matching_endpoints')
        bucket = admission(conn, settings, tenant_id, len(endpoints))
        now = bucket['now_at']
        event = conn.execute('''
            INSERT INTO events (id, tenant_id, idempotency_key, raw_payload, accepted_at)
            VALUES (gen_random_uuid(), %s, %s, %s, %s) RETURNING id, tenant_id, accepted_at
        ''', (tenant_id, key, raw, now)).fetchone()
        deliveries = conn.execute('''
            INSERT INTO deliveries (id, tenant_id, event_id, endpoint_id, available_at, created_at, deadline)
            SELECT gen_random_uuid(), %s, %s, endpoint_id, %s, %s, %s
            FROM unnest(%s::uuid[]) AS endpoint_id
        ''', (tenant_id, event['id'], now, now, now + timedelta(seconds=settings.delivery_lifetime),
              [row['id'] for row in endpoints]))
        if deliveries.rowcount != len(endpoints):
            reject(503, 'incomplete_fanout')
        debit = conn.execute('UPDATE tenants SET token_balance = %s, last_refill = %s WHERE id = %s',
                             (bucket['balance'] - 1, bucket['refill_at'], tenant_id))
        if debit.rowcount != 1:
            reject(503, 'debit_failed')
        result = receipt(conn, event)
    emit('acceptance', tenant_id=tenant_id, event_id=event['id'], deliveries=len(endpoints))
    return result


def admission(conn, settings, tenant_id, fanout):
    """Count delayed retries too. Sample the database clock once after taking the guard."""
    used = conn.execute('''
        SELECT count(*) AS global_used, count(*) FILTER (WHERE tenant_id = %s) AS tenant_used
        FROM deliveries WHERE state IN ('ready', 'leased')
    ''', (tenant_id,)).fetchone()
    bucket = conn.execute('''
        SELECT backlog_cap, token_rate, now_at, GREATEST(last_refill, now_at) AS refill_at,
               LEAST(token_burst, token_balance + token_rate *
                     GREATEST(0, EXTRACT(EPOCH FROM now_at - last_refill))) AS balance
        FROM tenants CROSS JOIN (SELECT clock_timestamp() AS now_at) clock
        WHERE id = %s
    ''', (tenant_id,)).fetchone()
    if used['tenant_used'] + fanout > bucket['backlog_cap']:
        reject(429, 'tenant_backlog')
    if used['global_used'] + fanout > settings.global_cap:
        reject(503, 'global_backlog')
    if bucket['balance'] < 1:
        reject(429, 'tenant_rate', math.ceil((1 - bucket['balance']) / bucket['token_rate']))
    return bucket
