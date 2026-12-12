import json
from dataclasses import replace
from uuid import UUID

import psycopg
import pytest
from fastapi.testclient import TestClient

from app.api import create_app
from scripts.subscription_demo import demonstrate
from tests.test_intake import RAW, bucket, counts, create, headers, race, send


def test_demo_routing_and_exact_bytes(service):
    service.client.headers.update(headers(service))
    demonstrate(service.client, service.conn, service.alpha)


def test_only_original_canonical_destination_and_exact_fields(service):
    prefix = f'http://receiver:9000/hooks/{service.alpha}/'
    url = prefix + 'orders'
    invalid = [url.replace('http:', 'https:'), url.replace('receiver', 'localhost'),
               url.replace('receiver', 'user@receiver'), url.replace('receiver', 'RECEIVER'),
               url.replace('9000', '9001'), url.replace(':9000', ''), url.replace('9000', '09000'),
               url.replace(service.alpha, service.beta), url.replace(service.alpha, service.alpha.upper()),
               url.replace('/hooks', '/%68ooks'), url.replace('orders', '%6frders'), None, 42,
               *(prefix + slug for slug in ('', '1', '_x', 'a-b', 'a.b', 'A', 'a\n', 'a' * 33,
                                             'a/', 'a/b', '/a', 'a?', 'a?q=1', 'a#', 'a#b'))]
    def post(body):
        return service.client.post('/v1/endpoints', headers=headers(service), json=body)
    for value in invalid:
        assert post({'url': value, 'event_types': ['*']}).status_code == 422, value
    assert post({'url': url}).status_code == 422
    assert post({'url': url, 'event_types': ['*'], 'tenant_id': service.beta}).status_code == 422
    result = create(service, 'a' + '0_' * 15 + 'z')
    assert result.status_code == 201 and set(result.json()) == {'endpoint_id'}
    row, = service.conn.execute('SELECT * FROM endpoints').fetchall()
    assert row['id'] == UUID(result.json()['endpoint_id']) and row['receiver_url'] == prefix + 'a' + '0_' * 15 + 'z'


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
    for bad in (None, '*', [], ['a', 'a'], ['*', 'a'], ['*', '*'], names + ['other']):
        assert create(service, event_types=bad).status_code == 422
    assert create(service, 'audit').status_code == 201
    before = bucket(service)
    for bad in (None, 1, [], {}, '', 'a' * 65, 'A', 'é', 'x.y', 'x-y', 'a0', '_a', 'a_', 'a__b', 'a\n'):
        assert create(service, event_types=[bad]).status_code == 422
        assert send(service, raw=json.dumps({'type': bad}).encode()).status_code == 422
    for raw in (b'{}', b'{"type":"*"}'):
        assert send(service, raw=raw).status_code == 422
    assert bucket(service) == before
    assert create(service, event_types=names).status_code == 201
    for name in (names[0], names[-1]):
        assert len(send(service, key=name, raw=json.dumps({'type': name}).encode()).json()['deliveries']) == 2


@pytest.mark.parametrize('global_limit', [False, True])
def test_matching_fanout_capacity_and_frozen_receipt(service, global_limit):
    create(service, event_types=['order_created'])
    create(service, 'backup', event_types=['other'])
    settings = replace(service.settings, global_cap=2) if global_limit else service.settings
    if not global_limit:
        service.conn.execute('UPDATE tenants SET backlog_cap = 2')
    with TestClient(create_app(settings)) as client:
        first = client.post('/v1/events', headers=headers(service), content=RAW)
        assert first.status_code == 202 and len(first.json()['deliveries']) == 1
        create(service, 'audit')
        before = bucket(service)
        duplicate = client.post('/v1/events', headers=headers(service), content=RAW)
        assert duplicate.status_code == 202 and duplicate.json() == first.json()
        conflict = client.post('/v1/events', headers=headers(service), content=b'{"type":null}')
        assert conflict.status_code == 409 and conflict.json()['detail'] == 'idempotency_conflict'
        result = client.post('/v1/events', headers=headers(service, key='new'), content=RAW)
        assert result.status_code == (503 if global_limit else 429)
        assert bucket(service) == before
    assert counts(service)['deliveries'] == 1


def test_endpoint_and_subscriptions_rollback(service):
    service.conn.execute("ALTER TABLE subscriptions ADD CONSTRAINT fail_second CHECK (event_type <> 'b')")
    try:
        with pytest.raises(psycopg.errors.CheckViolation):
            create(service, event_types=['a', 'b'])
        for table in ('endpoints', 'subscriptions'):
            assert service.conn.execute('SELECT count(*) AS n FROM ' + table).fetchone()['n'] == 0
    finally:
        service.conn.execute('ALTER TABLE subscriptions DROP CONSTRAINT fail_second')
    assert create(service, event_types=['a', 'b']).status_code == 201


def test_subscription_constraints(service):
    endpoint = create(service, event_types=['order_created']).json()['endpoint_id']
    for tenant, value, error in ((service.beta, '*', psycopg.errors.ForeignKeyViolation),
                                 (service.alpha, 'order_created', psycopg.errors.UniqueViolation),
                                 (service.alpha, 'a\n', psycopg.errors.CheckViolation),
                                 (service.alpha, 'a.b', psycopg.errors.CheckViolation)):
        with pytest.raises(error):
            service.conn.execute('INSERT INTO subscriptions VALUES (%s, %s, %s)', (tenant, endpoint, value))


def test_concurrent_creation_and_publication(service):
    primary = create(service).json()['endpoint_id']
    creation, first = race(service, lambda s: create(s, 'backup', event_types=['order_created']), send)
    assert creation.status_code == 201 and first.status_code == 202
    both = sorted([primary, creation.json()['endpoint_id']])
    assert [d['endpoint_id'] for d in first.json()['deliveries']] in ([primary], both)
    assert send(service).json() == first.json()
    assert [d['endpoint_id'] for d in send(service, key='next').json()['deliveries']] == both
