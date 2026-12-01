"""Admission is serialized by one guard; no network calls occur in a transaction."""
import hashlib
import json
import math
import re
from datetime import timedelta
from uuid import uuid4

from fastapi import HTTPException

from app.queue_store import receipt
from app.metrics import emit


EVENT_TYPE_PATTERN = r'[A-Za-z0-9][A-Za-z0-9._-]{0,63}'


def valid_event_type(value):
    return isinstance(value, str) and re.fullmatch(EVENT_TYPE_PATTERN, value) is not None


def reject(status, reason, retry_after=None):
    headers = None
    if retry_after is not None:
        headers = {'Retry-After': str(retry_after)}
    raise HTTPException(status, detail={'reason': reason}, headers=headers)


def register_endpoint(pool, settings, tenant_id, alias, event_types=('*',)):
    if (not isinstance(event_types, (list, tuple)) or not 1 <= len(event_types) <= 16
            or any(value != '*' and not valid_event_type(value) for value in event_types)
            or len(set(event_types)) != len(event_types)
            or ('*' in event_types and len(event_types) != 1)):
        reject(422, 'invalid_event_types')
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
                subscriptions = conn.execute('''
                    SELECT event_type FROM subscriptions WHERE tenant_id = %s AND endpoint_id = %s
                ''', (tenant_id, existing['id'])).fetchall()
                if {row['event_type'] for row in subscriptions} != set(event_types):
                    reject(409, 'immutable_subscriptions_mismatch')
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
            for event_type in sorted(event_types):
                conn.execute('''
                    INSERT INTO subscriptions (tenant_id, endpoint_id, event_type) VALUES (%s, %s, %s)
                ''', (tenant_id, binding.id, event_type))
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
                emit('duplicate_submission', tenant_id=tenant_id, event_id=event['id'])
                return receipt(conn, event)

            # New events only: legacy accepted bytes must still return their original receipt.
            payload = json.loads(raw)
            event_type = payload.get('type')
            if 'type' in payload and not valid_event_type(event_type):
                reject(422, 'invalid_event_type')
            endpoints = conn.execute('''
                SELECT e.id FROM endpoints e WHERE e.tenant_id = %s
                  AND EXISTS (
                    SELECT 1 FROM subscriptions s
                    WHERE s.tenant_id = e.tenant_id AND s.endpoint_id = e.id
                      AND (s.event_type = '*' OR s.event_type = %s)
                  )
                ORDER BY e.alias, e.id
            ''', (tenant_id, event_type)).fetchall()
            fanout = len(endpoints)
            if fanout == 0:
                registered = conn.execute('SELECT 1 FROM endpoints WHERE tenant_id = %s LIMIT 1',
                                          (tenant_id,)).fetchone()
                reject(422, 'no_matching_endpoints' if registered else 'no_endpoints')
            bucket = admission(conn, settings, tenant_id, fanout)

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
    emit('acceptance', tenant_id=tenant_id, event_id=event['id'], deliveries=fanout)
    return result


def admission(conn, settings, tenant_id, fanout):
    """Caller holds admission_guard; delayed retries count as outstanding work."""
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
    return bucket


def replay(pool, settings, tenant_id, delivery_id, expected_run, reason):
    with pool.connection() as conn:
        with conn.transaction():
            conn.execute('SELECT singleton FROM admission_guard FOR UPDATE').fetchone()
            delivery = conn.execute('''
                SELECT * FROM deliveries WHERE tenant_id = %s AND id = %s FOR UPDATE
            ''', (tenant_id, delivery_id)).fetchone()
            if delivery is None:
                reject(404, 'not_found')
            previous = conn.execute('''
                SELECT * FROM replays WHERE delivery_id = %s AND from_run = %s
            ''', (delivery_id, expected_run)).fetchone()
            if previous is not None:
                emit('duplicate_replay', tenant_id=tenant_id, delivery_id=delivery_id, from_run=expected_run)
                return previous
            if delivery['state'] != 'dead' or delivery['run'] != expected_run:
                reject(409, 'replay_conflict')
            now = conn.execute('SELECT clock_timestamp() AS now').fetchone()['now']
            if now - delivery['created_at'] > timedelta(seconds=settings.replay_max_age):
                reject(410, 'replay_too_old')
            bucket = admission(conn, settings, tenant_id, 1)
            conn.execute('''
                UPDATE deliveries SET state = 'ready', run = run + 1, claim_count = 0,
                    available_at = %s, deadline = %s, lease_until = NULL, terminal_at = NULL,
                    last_status = NULL, last_outcome = NULL WHERE id = %s
            ''', (bucket['now_at'], bucket['now_at'] + timedelta(seconds=settings.delivery_lifetime), delivery_id))
            result = conn.execute('''
                INSERT INTO replays (delivery_id, from_run, to_run, operator, reason, replayed_at)
                VALUES (%s, %s, %s, 'provisioned-operator', %s, %s) RETURNING *
            ''', (delivery_id, expected_run, expected_run + 1, reason, bucket['now_at'])).fetchone()
            conn.execute('UPDATE tenants SET token_balance = %s, last_refill = %s WHERE id = %s',
                         (bucket['balance'] - 1, bucket['refill_at'], tenant_id))
    emit('replay', tenant_id=tenant_id, delivery_id=delivery_id, from_run=expected_run)
    return result
