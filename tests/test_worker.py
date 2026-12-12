from datetime import datetime, timedelta, timezone
from unittest.mock import Mock
from uuid import UUID

import httpx
import pytest

from app.circuit_breaker import health
from app.policy import decision
from app.queue_store import Claim
from app.settings import Settings
from app.worker import make_client, send_once


NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
CLAIM = Claim(UUID(int=1), UUID(int=2), UUID(int=3), 1,
              NOW + timedelta(minutes=10), f'http://receiver:9000/hooks/{UUID(int=2)}/orders',
              b'{ "type": "order_created" }\n')
KEYS = {str(CLAIM.tenant_id): 'secret'}


def check(outcome, state, signal, reason):
    assert health(outcome) == signal
    assert decision(outcome, 1, CLAIM.deadline, NOW, Settings('', ()), lambda *_: 0) == (state, NOW, reason)


@pytest.mark.parametrize('status,state,signal', [
    (200, 'succeeded', 'healthy'), (204, 'succeeded', 'healthy'), (299, 'succeeded', 'healthy'),
    (302, 'dead', 'healthy'), (307, 'dead', 'healthy'), (400, 'dead', 'healthy'), (499, 'dead', 'healthy'),
    (408, 'ready', 'failure'), (429, 'ready', 'failure'), (500, 'ready', 'failure'),
    (503, 'ready', 'failure'), (599, 'ready', 'failure')])
def test_one_signed_send_per_call_and_unread_stream_closed(monkeypatch, status, state, signal):
    calls = []

    class Body(httpx.SyncByteStream):
        def __iter__(self):
            pytest.fail('Response body must not be read')

    def receive(request):
        assert request.content == CLAIM.raw_payload and 'cookie' not in request.headers
        assert request.extensions['timeout'] == {'connect': 2, 'read': 5, 'write': 5, 'pool': 1}
        headers = {'Set-Cookie': 'cross_tenant=bad', 'Location': '/other', 'Retry-After': '600'}
        response = httpx.Response(status, headers=headers, stream=Body())
        calls.append(response)
        return response

    transport = Mock(return_value=httpx.MockTransport(receive))
    monkeypatch.setattr(httpx, 'HTTPTransport', transport)
    with make_client(3) as client:
        transport.assert_called_once_with(verify=True, trust_env=False, retries=0,
                                          limits=httpx.Limits(max_connections=3, max_keepalive_connections=3))
        assert not client.trust_env and not client.follow_redirects
        client.follow_redirects = True  # send_once must disable them even on this client.
        for timestamp in (100, 101):
            outcome = send_once(client, CLAIM, KEYS, clock=lambda: timestamp)
            assert outcome.status == status and calls[-1].is_closed
            check(outcome, state, signal, f'http_{status}')
    first, second = (r.request.headers for r in calls)
    assert first['webhook-delivery-id'] == second['webhook-delivery-id'] == str(CLAIM.id)
    assert first['webhook-timestamp'] == '100' and second['webhook-timestamp'] == '101'
    assert first['webhook-signature'] != second['webhook-signature']


def test_classifier_error_still_closes_stream(monkeypatch):
    response = httpx.Response(503, stream=httpx.ByteStream(b'ignored'))
    monkeypatch.setattr('app.worker.http_outcome', Mock(side_effect=RuntimeError))
    with httpx.Client(transport=httpx.MockTransport(lambda request: response)) as client:
        with pytest.raises(RuntimeError):
            send_once(client, CLAIM, KEYS)
        assert response.is_closed and not response.is_stream_consumed


@pytest.mark.parametrize('error,reason,signal', [
    (httpx.PoolTimeout, 'pool_timeout', 'neutral'), (httpx.ReadTimeout, 'timeout', 'failure'),
    (httpx.ConnectTimeout, 'timeout', 'failure'), (httpx.WriteTimeout, 'timeout', 'failure'),
    (httpx.ConnectError, 'connection_error', 'failure'), (httpx.ReadError, 'connection_interrupted', 'failure'),
    (httpx.WriteError, 'connection_interrupted', 'failure'), (httpx.RemoteProtocolError, 'connection_interrupted', 'failure')])
def test_transport_failure_without_internal_retry(error, reason, signal):
    calls = []
    def fail(request):
        calls.append(request)
        raise error('sensitive text must not be retained')
    with httpx.Client(transport=httpx.MockTransport(fail)) as client:
        check(send_once(client, CLAIM, KEYS), 'ready', signal, reason)
    assert len(calls) == 1


@pytest.mark.parametrize('error', [httpx.InvalidURL, httpx.UnsupportedProtocol, httpx.LocalProtocolError, RuntimeError])
def test_local_errors_reach_scheduler(error):
    def fail(request):
        raise error('unexpected local error')
    with httpx.Client(transport=httpx.MockTransport(fail)) as client:
        with pytest.raises(KeyError):
            send_once(client, CLAIM, {})
        with pytest.raises(error):
            send_once(client, CLAIM, KEYS)
