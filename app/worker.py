"""One HTTP attempt. No database access, sleeping, or automatic retries."""
import ssl
import time

import httpx

from app.policy import Outcome, http_outcome
from app.signing import signed_headers


def make_client(workers):
    limits = httpx.Limits(max_connections=workers, max_keepalive_connections=workers)
    transport = httpx.HTTPTransport(verify=True, trust_env=False, retries=0, limits=limits)
    return httpx.Client(transport=transport, follow_redirects=False, trust_env=False,
                        timeout=httpx.Timeout(connect=2, read=5, write=5, pool=1))


def send_once(client, claim, signing_keys, clock=time.time):
    secret = signing_keys.get(str(claim.tenant_id))
    if not isinstance(secret, str) or not secret:
        return Outcome('terminal', 'missing_secret')
    try:
        # A standalone Request avoids forwarding cookies saved from another tenant.
        request = httpx.Request('POST', claim.receiver_url, content=claim.raw_payload)
        request.headers.update(signed_headers(secret.encode(), int(clock()), request.url.raw_path.decode('ascii'),
                                              claim.endpoint_id, claim.id, claim.raw_payload))
        response = client.send(request, stream=True, follow_redirects=False)
        try:
            return http_outcome(response.status_code, response.headers.get('Retry-After'))
        finally:
            response.close()  # Headers suffice; never buffer or drain the response body.
    except (httpx.InvalidURL, httpx.UnsupportedProtocol, httpx.LocalProtocolError):
        return Outcome('terminal', 'invalid_destination')
    except httpx.TimeoutException:
        return Outcome('transient', 'timeout')
    except httpx.ConnectError as exc:
        cause = exc
        while cause is not None:
            if isinstance(cause, ssl.SSLCertVerificationError):
                return Outcome('terminal', 'tls_certificate')
            cause = cause.__cause__
        return Outcome('transient', 'connection_error')
    except (httpx.NetworkError, httpx.RemoteProtocolError):
        return Outcome('transient', 'connection_interrupted')
    # Unexpected exceptions propagate to the scheduler; the lease remains recoverable.
