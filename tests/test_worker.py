from datetime import datetime, timedelta, timezone
from unittest.mock import Mock
from uuid import UUID

import httpx
import pytest

from app.policy import INCONCLUSIVE, TRANSIENT, Outcome, http_outcome
from app.queue_store import Claim
from app.worker import make_client, send_once


NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
CLAIM = Claim(UUID(int=1), UUID(int=2), UUID(int=3), 1,
              NOW + timedelta(minutes=10), f'http://receiver:9000/hooks/{UUID(int=2)}/orders',
              b'{ "type": "order_created" }\n')
KEYS = {str(CLAIM.tenant_id): 'secret'}


def test_one_signed_send_per_call_and_unread_stream_closed(monkeypatch):
    calls = []

    def receive(request):
        assert request.content == CLAIM.raw_payload and 'cookie' not in request.headers
        assert request.extensions['timeout'] == {'connect': 2, 'read': 5, 'write': 5, 'pool': 1}
        headers = {'Set-Cookie': 'cross_tenant=bad', 'Location': '/other', 'Retry-After': '600'}
        response = httpx.Response(503 if calls else 307, headers=headers, stream=httpx.ByteStream(b'unread'))
        calls.append(response)
        return response

    transport = Mock(return_value=httpx.MockTransport(receive))
    monkeypatch.setattr(httpx, 'HTTPTransport', transport)
    with make_client(3) as client:
        transport.assert_called_once_with(verify=True, trust_env=False, retries=0,
                                          limits=httpx.Limits(max_connections=3, max_keepalive_connections=3))
        assert not client.trust_env and not client.follow_redirects
        client.follow_redirects = True  # send_once must disable them even on this client.
        for timestamp, status in [(100, 307), (101, 503)]:
            outcome = send_once(client, CLAIM, KEYS, clock=lambda: timestamp)
            assert outcome == http_outcome(status) and calls[-1].is_closed and not calls[-1].is_stream_consumed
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


@pytest.mark.parametrize('error,reason', [
    (httpx.PoolTimeout, 'pool_timeout'), (httpx.ReadTimeout, 'timeout'),
    (httpx.ConnectTimeout, 'timeout'), (httpx.WriteTimeout, 'timeout'),
    (httpx.ConnectError, 'connection_error'), (httpx.ReadError, 'connection_interrupted'),
    (httpx.WriteError, 'connection_interrupted'), (httpx.RemoteProtocolError, 'connection_interrupted')])
def test_transport_failure_without_internal_retry(error, reason):
    fail = Mock(side_effect=error('sensitive text must not be retained'))
    with httpx.Client(transport=httpx.MockTransport(fail)) as client:
        expected = INCONCLUSIVE if error is httpx.PoolTimeout else TRANSIENT
        assert send_once(client, CLAIM, KEYS) == Outcome(expected, reason)
    fail.assert_called_once()


@pytest.mark.parametrize('error', [httpx.InvalidURL, httpx.UnsupportedProtocol, httpx.LocalProtocolError, RuntimeError])
def test_local_errors_reach_scheduler(error):
    fail = Mock(side_effect=error('unexpected local error'))
    with httpx.Client(transport=httpx.MockTransport(fail)) as client:
        with pytest.raises(KeyError):
            send_once(client, CLAIM, {})
        with pytest.raises(error):
            send_once(client, CLAIM, KEYS)
