from uuid import uuid4

import psycopg
import pytest

from tests.test_intake import create, send


def test_durable_postgres_and_transaction_settings(service):
    with service.app.state.pool.connection() as conn:
        with conn.transaction():
            assert conn.execute('SHOW transaction_isolation').fetchone()['transaction_isolation'] == 'read committed'
            assert conn.execute('SHOW timezone').fetchone()['TimeZone'] == 'UTC'
    for setting in ('fsync', 'synchronous_commit', 'full_page_writes'):
        assert service.conn.execute('SHOW ' + setting).fetchone()[setting] == 'on'
    assert 170000 <= int(service.conn.execute('SHOW server_version_num').fetchone()['server_version_num']) < 180000


def test_tenant_composite_foreign_keys(service):
    create(service)
    create(service, tenant='beta')
    event = send(service).json()['event_id']
    beta = service.conn.execute('SELECT id FROM endpoints WHERE tenant_id = %s', (service.beta,)).fetchone()['id']
    for tenant, endpoint in [(service.alpha, beta), (service.beta, beta)]:
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            service.conn.execute('''
                INSERT INTO deliveries (id, tenant_id, event_id, endpoint_id, available_at, deadline)
                VALUES (%s, %s, %s, %s, now(), now() + interval '1 day')
            ''', (uuid4(), tenant, event, endpoint))


@pytest.mark.parametrize('assignment', ["state = 'unknown'", "state = 'leased'", "state = 'dead'",
                                        "lease_until = now()", 'claim_count = -1',
                                        "state = 'leased', lease_until = now()",
                                        "deadline = available_at - interval '1 second'",
                                        "last_outcome = repeat('a', 257)"])
def test_delivery_checks(service, assignment):
    create(service)
    send(service)
    with pytest.raises(psycopg.errors.CheckViolation):
        service.conn.execute('UPDATE deliveries SET ' + assignment)


def test_indexes_present(service):
    rows = service.conn.execute("SELECT indexname FROM pg_indexes WHERE schemaname = 'public'").fetchall()
    indexes = {row['indexname'] for row in rows}
    assert {'ready_global', 'ready_tenant', 'expired_leases', 'outstanding_tenant'} <= indexes
    assert not {'ready_deadlines', 'event_deliveries'} & indexes
    key = service.conn.execute("SELECT pg_get_constraintdef(oid) AS def FROM pg_constraint "
                               "WHERE conrelid = 'attempts'::regclass AND contype = 'p'").fetchone()
    assert key['def'] == 'PRIMARY KEY (delivery_id, claim_number)'
