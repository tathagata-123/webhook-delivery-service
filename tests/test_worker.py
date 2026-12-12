import ssl
from datetime import datetime, timezone
from uuid import UUID

import httpx
import pytest

from app.queue_store import Claim
from app.worker import send_once


CLAIM = Claim(UUID(int=1), UUID(int=2), UUID(int=3), 1, 1,
              datetime.now(timezone.utc), f'http://receiver:9000/hooks/{UUID(int=2)}/orders',
              b'{ "type": "order_created" }\n')
KEYS = {str(CLAIM.tenant_id): 'secret'}


def test_stream_close_exact_bytes_fresh_timestamp_and_no_cookies():
    calls = []
    class Body(httpx.SyncByteStream):
        def __iter__(self):
            pytest.fail('Response body must not be read')
        def close(self):
            calls.append('closed')
    def receive(request):
        assert request.content == CLAIM.raw_payload
        assert 'cookie' not in request.headers
        assert request.extensions['timeout'] == {'connect': 2, 'read': 5, 'write': 5, 'pool': 1}
        calls.append(dict(request.headers))
        return httpx.Response(204, headers={'Set-Cookie': 'cross_tenant=bad'}, stream=Body())
    with httpx.Client(transport=httpx.MockTransport(receive),
                      timeout=httpx.Timeout(connect=2, read=5, write=5, pool=1)) as client:
        for timestamp in (100, 101):
            assert send_once(client, CLAIM, KEYS, clock=lambda: timestamp).kind == 'success'
    assert calls[1] == calls[3] == 'closed'
    assert calls[0]['webhook-delivery-id'] == calls[2]['webhook-delivery-id'] == str(CLAIM.id)
    assert calls[0]['webhook-timestamp'] == '100' and calls[2]['webhook-timestamp'] == '101'
    assert calls[0]['webhook-signature'] != calls[2]['webhook-signature']


@pytest.mark.parametrize('error,kind,category', [
    (httpx.ConnectTimeout, 'transient', 'timeout'), (httpx.ReadTimeout, 'transient', 'timeout'),
    (httpx.WriteTimeout, 'transient', 'timeout'), (httpx.PoolTimeout, 'transient', 'timeout'),
    (httpx.ConnectError, 'transient', 'connection_error'), (httpx.ReadError, 'transient', 'connection_interrupted'),
    (httpx.WriteError, 'transient', 'connection_interrupted'),
    (httpx.RemoteProtocolError, 'transient', 'connection_interrupted'),
    (httpx.InvalidURL, 'terminal', 'invalid_destination'),
    (httpx.UnsupportedProtocol, 'terminal', 'invalid_destination'),
    (httpx.LocalProtocolError, 'terminal', 'invalid_destination')])
def test_transport_failures_no_retry(error, kind, category):
    calls = []
    def fail(request):
        calls.append(request)
        raise error('sensitive text must not be retained')
    with httpx.Client(transport=httpx.MockTransport(fail)) as client:
        outcome = send_once(client, CLAIM, KEYS)
    assert (outcome.kind, outcome.category, outcome.status) == (kind, category, None)
    assert len(calls) == 1


def test_permanent_tls_missing_secret_and_unexpected_exception():
    def fail(request):
        raise httpx.ConnectError('secret') from ssl.SSLCertVerificationError('certificate failure')
    with httpx.Client(transport=httpx.MockTransport(fail)) as client:
        assert send_once(client, CLAIM, {}).category == 'missing_secret'
        assert send_once(client, CLAIM, KEYS).category == 'tls_certificate'
    def unexpected(request):
        raise RuntimeError('uncertain result')
    with httpx.Client(transport=httpx.MockTransport(unexpected)) as client:
        with pytest.raises(RuntimeError):
            send_once(client, CLAIM, KEYS)


def test_redirect_not_followed():
    calls = []
    def redirect(request):
        calls.append(request)
        return httpx.Response(302, headers={'Location': 'https://other.test'})
    with httpx.Client(transport=httpx.MockTransport(redirect), follow_redirects=True) as client:
        assert send_once(client, CLAIM, KEYS).kind == 'terminal'
    assert len(calls) == 1
