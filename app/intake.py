"""Serialize routing and admission per tenant. Reserve global capacity last."""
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
def guarded(pool, tenant_id):
    with pool.connection() as conn, conn.transaction():
        # At READ COMMITTED the next statement sees the previous holder's commit.
        if not conn.execute('SELECT id FROM tenants WHERE id = %s FOR UPDATE', (tenant_id,)).fetchone():
            reject(503, 'missing_tenant')
        guard = conn.execute('SELECT outstanding FROM admission_guard WHERE singleton').fetchone()
        if guard is None:
            reject(503, 'missing_guard')
        yield conn, guard['outstanding']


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

    with guarded(pool, tenant_id) as (conn, _):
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
    result, duplicate = store_event(pool, settings, tenant_id, key, raw, body)
    emit('duplicate_submission' if duplicate else 'acceptance', tenant_id=tenant_id,
         event_id=result['event_id'], deliveries=len(result['deliveries']))
    return result


def store_event(pool, settings, tenant_id, key, raw, body):
    with guarded(pool, tenant_id) as (conn, global_used):
        event = conn.execute('''
            SELECT id, tenant_id, accepted_at, raw_payload FROM events
            WHERE tenant_id = %s AND idempotency_key = %s
        ''', (tenant_id, key)).fetchone()
        if event:
            if event['raw_payload'] != raw:
                reject(409, 'idempotency_conflict')
            return receipt(conn, event), True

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
        fanout = len(endpoints)
        bucket = admission(conn, settings, tenant_id, fanout, global_used)
        now = bucket['now_at']
        deadline = now + timedelta(seconds=settings.delivery_lifetime)
        event = conn.execute('''
            INSERT INTO events (id, tenant_id, idempotency_key, raw_payload, accepted_at)
            VALUES (gen_random_uuid(), %s, %s, %s, %s) RETURNING id, tenant_id, accepted_at
        ''', (tenant_id, key, raw, now)).fetchone()
        deliveries = conn.execute('''
            INSERT INTO deliveries (id, tenant_id, event_id, endpoint_id, available_at, deadline)
            SELECT gen_random_uuid(), %s, %s, endpoint_id, %s, %s
            FROM unnest(%s::uuid[]) AS endpoint_id
        ''', (tenant_id, event['id'], now, deadline,
              [row['id'] for row in endpoints]))
        if deliveries.rowcount != fanout:
            reject(503, 'incomplete_fanout')
        debit = conn.execute('''
            UPDATE tenants SET token_balance = %s, last_refill = %s, outstanding = outstanding + %s
            WHERE id = %s
        ''', (bucket['balance'] - 1, bucket['refill_at'], fanout, tenant_id))
        if debit.rowcount != 1:
            reject(503, 'debit_failed')
        result = receipt(conn, event)
        # Only this conditional write can award the last slots. A lost race
        # rolls back the key, fan-out, tenant count and debit together.
        reserved = conn.execute('''
            UPDATE admission_guard SET outstanding = outstanding + %s
            WHERE singleton AND outstanding + %s <= %s RETURNING clock_timestamp() AS reserved_at
        ''', (fanout, fanout, settings.global_cap)).fetchone()
        if reserved is None:
            reject(503, 'global_backlog')
        # RETURNING samples time after a possible guard lock wait. A WHERE
        # predicate could have passed before that wait began.
        if reserved['reserved_at'] >= deadline:
            reject(503, 'admission_expired')
    return result, False


def admission(conn, settings, tenant_id, fanout, global_used):
    """Sample database time once under the tenant lock."""
    bucket = conn.execute('''
        SELECT outstanding, backlog_cap, token_rate, now_at, GREATEST(last_refill, now_at) AS refill_at,
               GREATEST(0, EXTRACT(EPOCH FROM last_refill - now_at)) AS refill_delay,
               LEAST(token_burst, token_balance + token_rate *
                     GREATEST(0, EXTRACT(EPOCH FROM now_at - last_refill))) AS balance
        FROM tenants CROSS JOIN (SELECT clock_timestamp() AS now_at) clock
        WHERE id = %s
    ''', (tenant_id,)).fetchone()
    if bucket['outstanding'] + fanout > bucket['backlog_cap']:
        reject(429, 'tenant_backlog')
    # The unlocked observation preserves backlog-before-rate error precedence.
    if global_used + fanout > settings.global_cap:
        reject(503, 'global_backlog')
    if bucket['balance'] < 1:
        # After a clock regression the bucket is frozen until last_refill.
        wait = bucket['refill_delay'] + (1 - bucket['balance']) / bucket['token_rate']
        reject(429, 'tenant_rate', math.ceil(wait))
    return bucket
