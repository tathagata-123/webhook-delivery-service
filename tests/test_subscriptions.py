import json

import psycopg
import pytest

from tests.helpers import bucket, counts, create, send


def test_ingestion_routing(service, conn):
    subscriptions = {'primary': ['order_created', 'payment_completed'],
                     'backup': ['order_created', 'order_cancelled'], 'audit': ['*']}
    endpoints = {}
    for slug, types in subscriptions.items():
        result = create(service, slug, event_types=types)
        assert result.status_code == 201
        endpoints[slug] = result.json()['endpoint_id']
    for event_type, slugs in [('order_created', ['primary', 'backup', 'audit']),
                              ('payment_completed', ['primary', 'audit']),
                              ('order_cancelled', ['backup', 'audit']), ('customer_updated', ['audit'])]:
        raw = ('{ "type": "' + event_type + '", "order_id": 101 }\n').encode()
        first, duplicate = [send(service, event_type, raw) for _ in range(2)]
        assert first.status_code == duplicate.status_code == 202
        receipt = first.json()
        assert duplicate.json() == receipt
        assert [d['endpoint_id'] for d in receipt['deliveries']] == sorted(endpoints[s] for s in slugs)
        rows = conn.execute('''
            SELECT id::text AS delivery_id, endpoint_id::text FROM deliveries
            WHERE event_id = %s ORDER BY endpoint_id
        ''', (receipt['event_id'],)).fetchall()
        assert receipt['deliveries'] == rows
        event = conn.execute('SELECT raw_payload, accepted_at FROM events WHERE id = %s', (receipt['event_id'],)).fetchone()
        assert event['raw_payload'] == raw and event['accepted_at'].tzinfo
        print(event_type, sorted(slugs), 'identical duplicate and exact stored bytes')
    assert counts(service) == {'events': 4, 'deliveries': 8, 'attempts': 0}


def test_no_match_does_not_charge_or_reserve_key(service):
    before = bucket(service)
    create(service, event_types=['other'])
    beta = create(service, tenant='beta', event_types=['order_created']).json()['endpoint_id']
    response = send(service)
    assert response.status_code == 422 and response.json()['detail'] == 'no_matching_endpoints'
    assert counts(service)['events'] == 0 and bucket(service) == before
    audit = create(service, 'audit').json()['endpoint_id']
    for tenant, target in [('alpha', audit), ('beta', beta)]:
        assert [d['endpoint_id'] for d in send(service, tenant=tenant).json()['deliveries']] == [target]


def test_subscription_and_publish_bounds(service):
    names = ['a' * i for i in range(1, 16)] + ['z' * 64]
    for bad in (['a', 'a'], ['*', 'a'], names + ['other'], ['a' * 65]):
        assert create(service, event_types=bad).status_code == 422
    create(service, 'audit')
    assert send(service, raw=b'{"type":"*"}').status_code == 422
    assert create(service, event_types=names).status_code == 201
    assert len(send(service, raw=json.dumps({'type': names[-1]}).encode()).json()['deliveries']) == 2


def test_endpoint_and_subscriptions_rollback(service, conn):
    conn.execute("ALTER TABLE subscriptions ADD CONSTRAINT fail_second CHECK (event_type <> 'b')")
    try:
        with pytest.raises(psycopg.errors.CheckViolation):
            create(service, event_types=['a', 'b'])
        assert not conn.execute('SELECT 1 FROM endpoints').fetchone()
        assert not conn.execute('SELECT 1 FROM subscriptions').fetchone()
    finally:
        conn.execute('ALTER TABLE subscriptions DROP CONSTRAINT fail_second')
    assert create(service, event_types=['a', 'b']).status_code == 201
