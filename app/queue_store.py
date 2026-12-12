"""Tenant-scoped reads and short scheduler transactions. Never perform HTTP here."""
import random
from dataclasses import dataclass, field
from datetime import datetime
from uuid import UUID

from fastapi import HTTPException

from app.metrics import emit
from app.policy import INCONCLUSIVE, Outcome, decision


def receipt(conn, event):
    rows = conn.execute('''
        SELECT id AS delivery_id, endpoint_id FROM deliveries
        WHERE tenant_id = %s AND event_id = %s ORDER BY endpoint_id
    ''', (event['tenant_id'], event['id'])).fetchall()
    return {'event_id': event['id'], 'accepted_at': event['accepted_at'], 'deliveries': rows}


def event_status(pool, tenant_id, event_id):
    with pool.connection() as conn:
        event = conn.execute('''
            SELECT e.id AS event_id, e.accepted_at,
                   json_agg(json_build_object(
                       'delivery_id', d.id, 'endpoint_id', d.endpoint_id,
                       'state', d.state, 'claim_count', d.claim_count, 'deadline', d.deadline,
                       'status', a.status, 'last_outcome', d.last_outcome
                   ) ORDER BY d.endpoint_id) AS deliveries
            FROM events e
            JOIN deliveries d ON (d.tenant_id, d.event_id) = (e.tenant_id, e.id)
            LEFT JOIN attempts a ON a.delivery_id = d.id AND a.claim_number = d.claim_count
            WHERE e.tenant_id = %s AND e.id = %s
            GROUP BY e.id
        ''', (tenant_id, event_id)).fetchone()
    if event is None:
        raise HTTPException(404, detail='not_found')
    return event


def delivery_status(pool, tenant_id, delivery_id):
    with pool.connection() as conn:
        delivery = conn.execute('''
            SELECT d.id, d.event_id, d.endpoint_id, d.state, d.claim_count, e.accepted_at,
                   d.available_at, d.deadline, d.lease_until, d.terminal_at, a.status, d.last_outcome
            FROM deliveries d JOIN events e ON (e.tenant_id, e.id) = (d.tenant_id, d.event_id)
            LEFT JOIN attempts a ON a.delivery_id = d.id AND a.claim_number = d.claim_count
            WHERE d.tenant_id = %s AND d.id = %s
        ''', (tenant_id, delivery_id)).fetchone()
    if delivery is None:
        raise HTTPException(404, detail='not_found')
    return delivery


@dataclass(frozen=True)
class Claim:
    id: UUID
    tenant_id: UUID
    endpoint_id: UUID
    claim_number: int
    deadline: datetime
    receiver_url: str = field(repr=False)
    raw_payload: bytes = field(repr=False)


def claim_one(conn, settings, blocked_tenants=(), blocked_endpoints=(), active_ids=(), tenant_id=None):
    """The dispatcher passes its lock-owning autocommit session; return only after commit."""
    with conn.transaction():
        tenant_filter = '' if tenant_id is None else 'AND d.tenant_id = %s'
        params = [settings.max_claims, list(blocked_tenants), list(blocked_endpoints), list(active_ids)]
        if tenant_id is not None:
            params.append(tenant_id)
        row = conn.execute(f'''
            SELECT d.id, d.tenant_id, d.endpoint_id, d.deadline, e.raw_payload, p.receiver_url
            FROM deliveries d JOIN events e ON e.id = d.event_id
                              JOIN endpoints p ON p.id = d.endpoint_id
            WHERE d.state = 'ready' AND d.available_at <= clock_timestamp()
              AND d.deadline > clock_timestamp() AND d.claim_count < %s
              AND NOT (d.tenant_id = ANY(%s::uuid[]))
              AND NOT (d.endpoint_id = ANY(%s::uuid[]))
              AND NOT (d.id = ANY(%s::uuid[]))
              {tenant_filter}
            ORDER BY d.available_at, d.id LIMIT 1
        ''', params).fetchone()
        if row is None:
            return None
        owned = conn.execute('''
            UPDATE deliveries SET state = 'leased', claim_count = claim_count + 1,
                lease_until = claimed_at + %s * interval '1 second'
            FROM (SELECT clock_timestamp() AS claimed_at) clock
            WHERE id = %s AND state = 'ready' AND available_at <= claimed_at
              AND deadline > claimed_at AND claim_count < %s
            RETURNING claim_count AS claim_number, claimed_at, lease_until
        ''', (settings.lease_seconds, row['id'], settings.max_claims)).fetchone()
        if owned is None:
            return None
        inserted = conn.execute('''
            INSERT INTO attempts (delivery_id, claim_number, claimed_at, lease_until)
            VALUES (%s, %s, %s, %s)
        ''', (row['id'], owned['claim_number'], owned['claimed_at'], owned['lease_until']))
        if inserted.rowcount != 1:
            raise RuntimeError('Claim did not create an attempt')
    # If COMMIT raises (including an uncertain commit), no claim escapes to a worker.
    claim = Claim(**row, claim_number=owned['claim_number'])
    emit('claim', tenant_id=claim.tenant_id, delivery_id=claim.id, claim_number=claim.claim_number)
    return claim


def finish(conn, delivery_id, claim_number, deadline, outcome, settings, uniform, *, expired=False):
    # The scheduler is the only writer. Match the count to the exact attempt we will close.
    comparison = '<=' if expired else '>'
    with conn.transaction():
        now = conn.execute('SELECT clock_timestamp() AS now').fetchone()['now']
        state, due, reason = decision(outcome, claim_number, deadline, now, settings, uniform)
        changed = conn.execute(f'''
            UPDATE deliveries SET state = %s, available_at = %s, lease_until = NULL,
                terminal_at = CASE WHEN %s IN ('succeeded', 'dead') THEN clock_timestamp() END,
                last_outcome = %s
            WHERE id = %s AND state = 'leased' AND claim_count = %s
              AND lease_until {comparison} clock_timestamp()
        ''', (state, due, state, reason, delivery_id, claim_number))
        if changed.rowcount == 0:
            return None
        closed = conn.execute('''
            UPDATE attempts SET finished_at = clock_timestamp(), status = %s, outcome = %s
            WHERE delivery_id = %s AND claim_number = %s AND finished_at IS NULL
        ''', (outcome.status, outcome.reason, delivery_id, claim_number))
        if closed.rowcount != 1:
            raise RuntimeError('Leased delivery has no open attempt')
    return state


def settle(conn, claim, outcome, settings, uniform=random.uniform):
    state = finish(conn, claim.id, claim.claim_number, claim.deadline, outcome, settings, uniform)
    emit('settlement' if state else 'stale_settlement', tenant_id=claim.tenant_id,
         delivery_id=claim.id, claim_number=claim.claim_number, outcome=outcome.reason, state=state)
    return state is not None


def sweep(conn, settings, uniform=random.uniform):
    rows = conn.execute('''
        SELECT id, tenant_id, state, claim_count, deadline FROM deliveries
        WHERE (state = 'leased' AND lease_until <= clock_timestamp())
           OR (state = 'ready' AND (deadline <= clock_timestamp() OR claim_count >= %s))
        ORDER BY COALESCE(lease_until, deadline), id LIMIT %s
    ''', (settings.max_claims, settings.sweep_limit)).fetchall()
    changed = 0
    for row in rows:
        if row['state'] == 'leased':
            state = finish(conn, row['id'], row['claim_count'], row['deadline'],
                           Outcome(INCONCLUSIVE, 'lease_expired'), settings, uniform, expired=True)
        else:
            # A single autocommit write. Ready expiry never creates or closes an attempt.
            result = conn.execute('''
                UPDATE deliveries SET state = 'dead', terminal_at = clock_timestamp(),
                    last_outcome = CASE WHEN claim_count >= %s THEN 'attempt_limit' ELSE 'deadline' END
                WHERE id = %s AND state = 'ready'
                  AND (deadline <= clock_timestamp() OR claim_count >= %s)
            ''', (settings.max_claims, row['id'], settings.max_claims))
            state = 'dead' if result.rowcount else None
        if state:
            changed += 1
            emit('expiry', tenant_id=row['tenant_id'], delivery_id=row['id'], state=state,
                 claim_number=row['claim_count'] if row['state'] == 'leased' else None)
    return changed
