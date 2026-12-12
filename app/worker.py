"""One HTTP attempt. No database access, sleeping, or automatic retries."""
import time

import httpx

from app.policy import INCONCLUSIVE, TRANSIENT, Outcome, http_outcome
from app.signing import signed_headers


def make_client(workers):
    limits = httpx.Limits(max_connections=workers, max_keepalive_connections=workers)
    transport = httpx.HTTPTransport(verify=True, trust_env=False, retries=0, limits=limits)
    return httpx.Client(transport=transport, follow_redirects=False, trust_env=False,
                        timeout=httpx.Timeout(connect=2, read=5, write=5, pool=1))


def send_once(client, claim, signing_keys, clock=time.time):
    secret = signing_keys[str(claim.tenant_id)]
    # Standalone requests never inherit cookies from earlier responses.
    request = httpx.Request('POST', claim.receiver_url, content=claim.raw_payload)
    request.headers.update(signed_headers(secret.encode(), int(clock()), request.url.raw_path.decode('ascii'),
                                          claim.endpoint_id, claim.id, claim.raw_payload))
    try:
        response = client.send(request, stream=True, follow_redirects=False)
        try:
            return http_outcome(response.status_code)
        finally:
            response.close()
    except httpx.PoolTimeout:
        return Outcome(INCONCLUSIVE, 'pool_timeout')
    except (httpx.ConnectTimeout, httpx.ReadTimeout, httpx.WriteTimeout):
        return Outcome(TRANSIENT, 'timeout')
    except httpx.ConnectError:
        return Outcome(TRANSIENT, 'connection_error')
    except (httpx.NetworkError, httpx.RemoteProtocolError):
        return Outcome(TRANSIENT, 'connection_interrupted')
