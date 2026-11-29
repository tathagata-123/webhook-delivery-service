"""Tenant-scoped reads and short scheduler transactions. Never perform HTTP here."""
import random
from dataclasses import dataclass, field
from datetime import datetime
from uuid import UUID

from fastapi import HTTPException

from app.policy import Outcome, decision
from app.metrics import emit


def receipt(conn, event):
    rows = conn.execute('''
        SELECT d.id AS delivery_id, d.endpoint_id, e.alias
        FROM deliveries d JOIN endpoints e ON e.id = d.endpoint_id
        WHERE d.tenant_id = %(tenant)s AND d.event_id = %(event)s
        ORDER BY e.alias, e.id
    ''', {'tenant': event['tenant_id'], 'event': event['id']}).fetchall()
    return {'event_id': event['id'], 'accepted_at': event['accepted_at'], 'deliveries': rows}


def event_status(pool, tenant_id, event_id):
    with pool.connection() as conn:
        with conn.transaction():
            event = conn.execute('SELECT * FROM events WHERE tenant_id = %s AND id = %s',
                                 (tenant_id, event_id)).fetchone()
            if event is None:
                raise HTTPException(404, detail={'reason': 'not_found'})
            result = receipt(conn, event)
            result['deliveries'] = conn.execute('''
                SELECT d.id AS delivery_id, d.endpoint_id, e.alias, d.state, d.run,
                       d.deadline, d.last_status, d.last_outcome
                FROM deliveries d JOIN endpoints e ON e.id = d.endpoint_id
                WHERE d.tenant_id = %s AND d.event_id = %s ORDER BY e.alias, e.id
            ''', (tenant_id, event_id)).fetchall()
    return result


def delivery_status(pool, tenant_id, delivery_id, after_generation, after_run, limit):
    with pool.connection() as conn:
        with conn.transaction():
            delivery = conn.execute('''
                SELECT id, event_id, endpoint_id, state, run, generation, claim_count,
                       created_at, available_at, deadline, lease_until, terminal_at,
                       last_status, last_outcome
                FROM deliveries WHERE tenant_id = %s AND id = %s
            ''', (tenant_id, delivery_id)).fetchone()
            if delivery is None:
                raise HTTPException(404, detail={'reason': 'not_found'})
            attempts = conn.execute('''
                SELECT generation, run, claim_number, claimed_at, lease_until,
                       started_at, finished_at, status, outcome
                FROM attempts WHERE delivery_id = %s AND generation > %s
                ORDER BY generation LIMIT %s
            ''', (delivery_id, after_generation, limit + 1)).fetchall()
            replays = conn.execute('''
                SELECT from_run, to_run, operator, reason, replayed_at
                FROM replays WHERE delivery_id = %s AND from_run > %s
                ORDER BY from_run LIMIT %s
            ''', (delivery_id, after_run, limit + 1)).fetchall()
            delivery['next_generation'] = attempts[limit - 1]['generation'] if len(attempts) > limit else None
            delivery['next_from_run'] = replays[limit - 1]['from_run'] if len(replays) > limit else None
            delivery['attempts'] = attempts[:limit]
            delivery['replays'] = replays[:limit]
    return delivery


@dataclass(frozen=True)
class Claim:
    id: UUID
    tenant_id: UUID
    endpoint_id: UUID
    generation: int
    run: int
    claim_number: int
    lease_until: datetime
    receiver_url: str = field(repr=False)
    secret_ref: str = field(repr=False)
    raw_payload: bytes = field(repr=False)


def claim_one(conn, settings, blocked_tenants=(), blocked_endpoints=(), active_ids=(), tenant_id=None):
    """The dispatcher passes its lock-owning autocommit session; return only after commit."""
    with conn.transaction():
        tenant_filter = '' if tenant_id is None else 'AND d.tenant_id = %s'
        params = [settings.max_claims, list(blocked_tenants), list(blocked_endpoints), list(active_ids)]
        if tenant_id is not None:
            params.append(tenant_id)
        row = conn.execute(f'''
            SELECT d.*, e.raw_payload, p.receiver_url, p.secret_ref
            FROM deliveries d JOIN events e ON e.id = d.event_id
                              JOIN endpoints p ON p.id = d.endpoint_id
            WHERE d.state = 'ready' AND d.available_at <= clock_timestamp()
              AND d.deadline > clock_timestamp() AND d.claim_count < %s
              AND NOT (d.tenant_id = ANY(%s::uuid[]))
              AND NOT (d.endpoint_id = ANY(%s::uuid[]))
              AND NOT (d.id = ANY(%s::uuid[]))
              {tenant_filter}
            ORDER BY d.available_at, d.id LIMIT 1 FOR UPDATE OF d SKIP LOCKED
        ''', params).fetchone()
        if row is None:
            return None
        owned = conn.execute('''
            UPDATE deliveries SET state = 'leased', generation = generation + 1,
                claim_count = claim_count + 1,
                lease_until = clock_timestamp() + %s * interval '1 second'
            WHERE id = %s AND state = 'ready' AND available_at <= clock_timestamp()
              AND deadline > clock_timestamp() AND claim_count < %s
            RETURNING generation, run, claim_count, lease_until, clock_timestamp() AS claimed_at
        ''', (settings.lease_seconds, row['id'], settings.max_claims)).fetchone()
        if owned is None:
            return None
        conn.execute('''
            INSERT INTO attempts (delivery_id, generation, run, claim_number, claimed_at, lease_until)
            VALUES (%s, %s, %s, %s, %s, %s)
        ''', (row['id'], owned['generation'], owned['run'], owned['claim_count'],
              owned['claimed_at'], owned['lease_until']))
        claim = Claim(row['id'], row['tenant_id'], row['endpoint_id'], owned['generation'],
                      owned['run'], owned['claim_count'], owned['lease_until'],
                      row['receiver_url'], row['secret_ref'], row['raw_payload'])
    # If COMMIT raises (including an uncertain commit), no claim escapes to a worker.
    emit('claim', tenant_id=claim.tenant_id, delivery_id=claim.id, generation=claim.generation, run=claim.run)
    return claim


def finish_locked(conn, row, outcome, settings, uniform, expired=False):
    """Caller holds the delivery lock. Close its attempt only if the fence succeeds."""
    now = conn.execute('SELECT clock_timestamp() AS now').fetchone()['now']
    state, due, reason = decision(outcome, row['claim_count'], row['deadline'], now, settings, uniform)
    # Only these two literal operators enter SQL. Real DB time at UPDATE is essential:
    # a transaction may have begun, or waited for this row, before the lease expired.
    comparison = '<=' if expired else '>'
    changed = conn.execute(f'''
        UPDATE deliveries SET state = %s, available_at = %s, lease_until = NULL,
            terminal_at = CASE WHEN %s IN ('succeeded', 'dead') THEN clock_timestamp() END,
            last_status = %s, last_outcome = %s
        WHERE id = %s AND state = 'leased' AND generation = %s
          AND lease_until {comparison} clock_timestamp()
        RETURNING id
    ''', (state, due, state, outcome.status, reason, row['id'], row['generation'])).fetchone()
    if changed is None:
        return False
    closed = conn.execute('''
        UPDATE attempts SET finished_at = clock_timestamp(), status = %s, outcome = %s
        WHERE delivery_id = %s AND generation = %s AND finished_at IS NULL
    ''', (outcome.status, outcome.category, row['id'], row['generation']))
    if closed.rowcount != 1:
        raise RuntimeError('Leased delivery has no open attempt')  # Roll back both writes.
    row['state'] = state
    return True


def settle(conn, claim, outcome, settings, uniform=random.uniform):
    with conn.transaction():
        row = conn.execute('SELECT * FROM deliveries WHERE id = %s FOR UPDATE', (claim.id,)).fetchone()
        if row is None or row['state'] != 'leased' or row['generation'] != claim.generation:
            changed = False
        else:
            changed = finish_locked(conn, row, outcome, settings, uniform)
    emit('settlement' if changed else 'stale_settlement', tenant_id=claim.tenant_id,
         delivery_id=claim.id, generation=claim.generation, outcome=outcome.category,
         state=row['state'] if row else None)
    return changed


def sweep(conn, settings, uniform=random.uniform):
    # Bounded discovery outside a transaction; every candidate is rechecked under lock.
    rows = conn.execute('''
        SELECT id FROM deliveries
        WHERE (state = 'leased' AND lease_until <= clock_timestamp())
           OR (state = 'ready' AND (deadline <= clock_timestamp() OR claim_count >= %s))
        ORDER BY COALESCE(lease_until, deadline), id LIMIT %s
    ''', (settings.max_claims, settings.sweep_limit)).fetchall()
    changed = 0
    for candidate in rows:
        before = changed
        with conn.transaction():
            row = conn.execute('''
                SELECT * FROM deliveries WHERE id = %s FOR UPDATE SKIP LOCKED
            ''', (candidate['id'],)).fetchone()
            if row is None:
                continue
            if row['state'] == 'leased':
                changed += finish_locked(conn, row, Outcome('transient', 'lease_expired'),
                                         settings, uniform, expired=True)
            elif row['state'] == 'ready':
                result = conn.execute('''
                    UPDATE deliveries SET state = 'dead', terminal_at = clock_timestamp(),
                        last_outcome = CASE WHEN claim_count >= %s THEN 'attempt_limit' ELSE 'deadline' END
                    WHERE id = %s AND state = 'ready'
                      AND (deadline <= clock_timestamp() OR claim_count >= %s)
                ''', (settings.max_claims, row['id'], settings.max_claims))
                changed += result.rowcount
        if changed != before:
            emit('expiry', tenant_id=row['tenant_id'], delivery_id=row['id'], generation=row['generation'],
                 state=row['state'] if row['lease_until'] else 'dead')
    return changed
