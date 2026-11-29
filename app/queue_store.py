"""Read receipts and tenant-scoped status. No sending or claims in Phase 1."""
from fastapi import HTTPException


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
