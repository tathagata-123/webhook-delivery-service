"""Tenant-scoped reads and short scheduler transactions. Never perform HTTP here."""
import random
import time
from dataclasses import dataclass, field
from datetime import datetime
from uuid import UUID

import psycopg
from fastapi import HTTPException

from app.metrics import emit
from app.policy import INCONCLUSIVE, Outcome, decision


LOCK_ID = 846237190214  # One session advisory lock per sender database.


def scheduler_elected(pool):
    # The bigint lock key appears in pg_locks as two unsigned 32-bit halves.
    # Inspect without acquiring the lock on a pooled connection.
    with pool.connection() as conn:
        return conn.execute('''
            SELECT EXISTS (
                SELECT FROM pg_locks
                WHERE locktype = 'advisory' AND mode = 'ExclusiveLock' AND granted
                  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
                  AND classid = %s AND objid = %s AND objsubid = 1
            ) AS elected
        ''', (LOCK_ID >> 32, LOCK_ID & 0xffffffff)).fetchone()['elected']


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


def live_leases(conn):
    """Slots reserved by this scheduler or a predecessor, keyed by attempt."""
    rows = conn.execute('''
        SELECT id, claim_count, tenant_id, endpoint_id FROM deliveries
        WHERE state = 'leased' AND lease_until > clock_timestamp()
    ''').fetchall()
    return {(r['id'], r['claim_count']): (r['tenant_id'], r['endpoint_id']) for r in rows}


def select_candidate(conn, filters, passes, last_tenant, stop):
    # Finish the ring at this priority before relaxing any limit. Include the
    # cursor itself on wrap so a lone eligible tenant can take another turn.
    ranges = ('',) if last_tenant is None else (
        'AND d.tenant_id > %(last_tenant)s', 'AND d.tenant_id <= %(last_tenant)s')
    for tenants, blocked, deferred in passes:
        params = dict(filters, blocked=list(blocked), last_tenant=last_tenant)
        tenant_filter = 'AND NOT (d.tenant_id = ANY(%(blocked_tenants)s::uuid[]))'
        order = 'd.available_at, d.id'
        if tenants is not None:
            params['tenants'] = tenants
            tenant_filter = 'AND d.tenant_id = ANY(%(tenants)s::uuid[])'
            if deferred:
                # Sort false before true only for the overdue sibling preference.
                params['deferred'] = list(deferred)
                order = '(d.endpoint_id = ANY(%(deferred)s::uuid[])), ' + order
            order = 'd.tenant_id, ' + order
        for boundary in ranges:
            if stop is not None and stop.is_set():
                return None
            # A stable search bound lets the index skip delayed rows. The write rechecks live time.
            row = conn.execute(f'''
                SELECT d.id, d.tenant_id, d.endpoint_id, d.deadline, e.raw_payload, p.receiver_url
                FROM deliveries d JOIN events e ON e.id = d.event_id
                                  JOIN endpoints p ON p.id = d.endpoint_id
                WHERE d.state = 'ready' AND d.available_at <= statement_timestamp()
                  AND d.deadline > statement_timestamp() AND d.claim_count < %(max_claims)s
                  AND NOT (d.endpoint_id = ANY(%(blocked)s::uuid[]))
                  AND NOT (d.id = ANY(%(active_ids)s::uuid[]))
                  {tenant_filter} {boundary}
                ORDER BY {order} LIMIT 1
            ''', params).fetchone()
            if row is not None:
                return row
    return None


def claim_one(conn, settings, blocked_tenants=(), blocked_endpoints=(), active_ids=(), *,
              fair_passes=None, last_tenant=None, stop=None):
    """The dispatcher passes its lock-owning autocommit session; return only after commit."""
    passes = fair_passes if fair_passes is not None else [(None, blocked_endpoints, ())]
    params = dict(max_claims=settings.max_claims, blocked_tenants=list(blocked_tenants),
                  active_ids=list(active_ids))
    with conn.transaction():
        row = select_candidate(conn, params, passes, last_tenant, stop)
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
    # A worker must never receive a claim whose commit is uncertain.
    claim = Claim(**row, claim_number=owned['claim_number'])
    emit('claim', tenant_id=claim.tenant_id, delivery_id=claim.id, claim_number=claim.claim_number)
    return claim


@dataclass
class Settlement:
    """Keep the HTTP result and jitter decision while a counter lock is busy."""
    outcome: Outcome
    transition: tuple | None = None


@dataclass
class SweepState:
    # Valid only for this scheduler session. A successor reads committed rows.
    after: tuple | None = None
    deferred: dict = field(default_factory=dict)


# Direct callers and shutdown get one retry. The active loop services peers first.
BLOCKED = 'counter_blocked'
SWEEP_BUDGET_S = 0.05
SETTLEMENT_TRIES = 2


def release_slot(conn, tenant_id):
    """Only a successful terminal transition can release a slot. Lock tenant first."""
    try:
        tenant = conn.execute('''
            UPDATE tenants SET outstanding = outstanding - 1 WHERE id = %s AND outstanding > 0
        ''', (tenant_id,))
        if tenant.rowcount != 1:
            raise RuntimeError('Missing or empty tenant counter')
        guard = conn.execute('''
            UPDATE admission_guard SET outstanding = outstanding - 1 WHERE singleton AND outstanding > 0
        ''')
        if guard.rowcount != 1:
            raise RuntimeError('Missing or empty global counter')
    except psycopg.errors.LockNotAvailable:
        # Only a counter statement timed out. Psycopg suppresses Rollback only
        # after a successful rollback on this same lock-owning session.
        raise psycopg.Rollback()


def finish(conn, delivery_id, claim_number, deadline, result, settings, uniform, *, expired=False,
           tries=SETTLEMENT_TRIES):
    comparison = '<=' if expired else '>'
    outcome = result.outcome
    for _ in range(tries):
        with conn.transaction():
            # Wall time can move backwards. Floor recorded times, never the lease predicate.
            clock = conn.execute('''
                SELECT clock_timestamp() AS wall, (
                    SELECT claimed_at FROM attempts WHERE delivery_id = %s AND claim_number = %s
                ) AS claimed_at
            ''', (delivery_id, claim_number)).fetchone()
            now = clock['wall']
            if clock['claimed_at'] is not None and now < clock['claimed_at']:
                now = clock['claimed_at']
                emit('clock_regression', delivery_id=delivery_id, claim_number=claim_number,
                     seconds=(now - clock['wall']).total_seconds())
            if result.transition is None:
                result.transition = decision(outcome, claim_number, deadline, now, settings, uniform)
            state, due, reason = result.transition
            terminal = state in ('succeeded', 'dead')
            changed = conn.execute(f'''
                UPDATE deliveries SET state = %s, available_at = %s, lease_until = NULL,
                    terminal_at = CASE WHEN %s THEN GREATEST(clock_timestamp(), %s) END,
                    last_outcome = %s
                WHERE id = %s AND state = 'leased' AND claim_count = %s
                  AND lease_until {comparison} clock_timestamp()
                RETURNING tenant_id, terminal_at
            ''', (state, now if terminal else due, terminal, now, reason, delivery_id, claim_number)).fetchone()
            if changed is None:
                return None
            closed = conn.execute('''
                UPDATE attempts SET finished_at = COALESCE(%s, GREATEST(clock_timestamp(), claimed_at)),
                    status = %s, outcome = %s
                WHERE delivery_id = %s AND claim_number = %s AND finished_at IS NULL
            ''', (changed['terminal_at'], outcome.status, outcome.reason, delivery_id, claim_number))
            if closed.rowcount != 1:
                raise RuntimeError('Leased delivery has no open attempt')
            if terminal:
                release_slot(conn, changed['tenant_id'])
            return state
    # Only the explicit, confirmed counter rollback can reach this line.
    return BLOCKED


def settle_result(conn, claim, result, settings, uniform, *, tries=SETTLEMENT_TRIES):
    state = finish(conn, claim.id, claim.claim_number, claim.deadline, result, settings, uniform, tries=tries)
    event = 'counter_blocked' if state == BLOCKED else ('settlement' if state else 'stale_settlement')
    emit(event, tenant_id=claim.tenant_id, delivery_id=claim.id, claim_number=claim.claim_number,
         outcome=result.outcome.reason, state=None if state == BLOCKED else state)
    return state


def settle(conn, claim, outcome, settings, uniform=random.uniform):
    state = settle_result(conn, claim, Settlement(outcome), settings, uniform)
    return state not in (None, BLOCKED)


def expire_ready(conn, delivery_id, max_claims):
    # Expiring a ready delivery leaves its attempt history intact.
    for _ in range(SETTLEMENT_TRIES):
        with conn.transaction():
            changed = conn.execute('''
                UPDATE deliveries SET state = 'dead', terminal_at = clock_timestamp(),
                    last_outcome = CASE WHEN claim_count >= %s THEN 'attempt_limit' ELSE 'deadline' END
                WHERE id = %s AND state = 'ready'
                  AND (deadline <= clock_timestamp() OR claim_count >= %s)
                RETURNING tenant_id
            ''', (max_claims, delivery_id, max_claims)).fetchone()
            if changed is None:
                return None
            release_slot(conn, changed['tenant_id'])
            return 'dead'
    return BLOCKED  # Still ready, so a later sweep can try again.


def sweep(conn, settings, uniform=random.uniform, *, progress=None):
    if progress is None:
        # Standalone calls on the same lock owner must also retain decisions.
        if not hasattr(conn, 'sweep_state'):
            conn.sweep_state = SweepState()
        progress = conn.sweep_state
    # Rotate only when work was deferred. Include the cursor on wrap for a lone row.
    order = 'COALESCE(lease_until, deadline), id'
    args = [settings.max_claims]
    if progress.after is not None:
        order = f'(({order}) <= (%s, %s)), ' + order
        args.extend(progress.after)
    rows = conn.execute(f'''
        SELECT id, tenant_id, state, claim_count, deadline, lease_until FROM deliveries
        WHERE (state = 'leased' AND lease_until <= statement_timestamp())
           OR (state = 'ready' AND (deadline <= statement_timestamp() OR claim_count >= %s))
        ORDER BY {order} LIMIT %s
    ''', (*args, settings.sweep_limit)).fetchall()
    changed = 0
    start = time.monotonic()
    progress.after = None
    for row in rows:
        if row['state'] == 'leased':
            key = (row['id'], row['claim_count'])
            result = progress.deferred.get(key) or Settlement(Outcome(INCONCLUSIVE, 'lease_expired'))
            state = finish(conn, row['id'], row['claim_count'], row['deadline'],
                           result, settings, uniform, expired=True)
            if state == BLOCKED:
                progress.deferred[key] = result
            else:
                progress.deferred.pop(key, None)
        else:
            state = expire_ready(conn, row['id'], settings.max_claims)
        if state == BLOCKED:
            emit('expiry_blocked', tenant_id=row['tenant_id'], delivery_id=row['id'])
        elif state:
            changed += 1
            emit('expiry', tenant_id=row['tenant_id'], delivery_id=row['id'], state=state,
                 claim_number=row['claim_count'] if row['state'] == 'leased' else None)
        # Yield between transactions, never interrupt a write or an uncertain commit.
        if state == BLOCKED or time.monotonic() - start >= SWEEP_BUDGET_S:
            progress.after = (row['lease_until'] or row['deadline'], row['id'])
            break
    return changed
