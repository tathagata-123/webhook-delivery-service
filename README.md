# Multi-tenant webhook delivery

A FastAPI service accepts events, stores one delivery per matching endpoint in PostgreSQL and sends signed HTTP requests to a local receiver. **A 202 receipt confirms durable acceptance.** The receiver can commit an effect even if the sender never sees the reply.

## Six delivery problems

The [local benchmark](experiments/README.md) measured revision `ba0809e5e12a6d1594095047c81ea758ebc06b42`. Policy comparisons use medians from three matched Docker trials, alternating which policy ran first. Latency runs from acceptance to successful completion, including preload wait. Admission and crash recovery were separate functional checks.

| Problem | Mechanism | Local result and trade-off |
|---|---|---|
| Duplicate publication | Commit the tenant’s key, exact bytes, full fan-out and one token debit together. | Two concurrent requests returned the same receipt for two deliveries. Both injected failures rolled back. A shared lock serializes admission across tenants. |
| Crash after receiver commit | Use numbered leases, a stable delivery ID and a transactional receiver inbox. | After SIGKILL the scheduler reclaimed the delivery 31 ms after lease expiry. Two arrivals produced one effect. With only one claim, a lost reply left the sender reporting `dead` despite a committed effect. |
| One tenant monopolizes the queue | Round-robin gives each eligible tenant a turn when a slot opens. FIFO is the default. | Healthy tenant p95 fell from **2.56 to 1.03 s** (59.7% median paired reduction). The busy tenant’s change ranged from −76 to +19 ms. |
| Publishers outpace delivery | Limit outstanding deliveries per tenant and globally. A token bucket separately limits events per second. | The sampled backlog peak fell from **181 to 18**. These peaks are lower bounds. Median accepted offers fell from 624 to 453. |
| Slow endpoints occupy all workers | Cap concurrent calls per tenant and per endpoint, including calls with expired leases. | Cutting the tenant cap from 8 to 2 reduced healthy tenant p95 from 2.56 to 0.70 s. Cutting only the endpoint cap from 8 to 2 reduced a healthy sibling’s p95 from 2.54 to 0.69 s, but throughput fell from 146.9 to 35.2 successes/s. |
| Repeated retries during an outage | An optional circuit breaker pauses claims for the endpoint. After cooldown and drain, one delivery probes for recovery. | Verified outage 503s fell from **176 to 10** per 240 deliveries (94.3% median paired reduction). Healthy tenant p95 fell from 4.04 to 0.60 s. Recovery detection lag rose from 0.193 to 1.005 s. |

## Architecture

```mermaid
flowchart LR
    P[Publisher] -->|Bearer token and key| A[FastAPI]
    A -->|Endpoints, events, status| Q[(Sender database)]
    D[Single scheduler] <-->|Claim and settle| Q
    D -->|Submit| W[HTTPX workers]
    W -->|Result| D
    W -->|Signed POST| R[FastAPI receiver]
    R --> I[(Receiver database)]
```

**Admission.** The bearer token identifies the tenant. `POST /v1/endpoints` registers a local URL and immutable subscriptions. `POST /v1/events` takes an `Idempotency-Key` header and a JSON object with a `type`. The receipt lists the event and its delivery IDs. Retry with the same tenant, key and bytes, including whitespace, to recover that receipt before quota checks.

Reusing an accepted key with a valid JSON object whose bytes differ returns 409. An event with no matching subscription returns 422. Tenant limits return 429 and global backlog or server saturation returns 503.

**Dispatch.** One PostgreSQL session holds the scheduler lock. The scheduler commits each claim and its attempt before the worker sends HTTP outside the transaction. Only the scheduler settles attempts. A late result cannot overwrite a newer claim. Transient failures use capped exponential backoff with full jitter. Pending calls keep their slots and prevent overlapping local attempts for the same delivery.

**Receiver and status.** The receiver verifies the HMAC, records the arrival, then commits the inbox key and business effect together in a separate transaction. Use `GET /v1/events/{event_id}` for the full fan-out or `GET /v1/deliveries/{delivery_id}` for one delivery’s timestamps, claim count and outcome. Unknown IDs and IDs owned by another tenant return 404.

## Run locally

Use Docker Compose v2+, Python 3.9+ and curl in one shell at the repository root. Start with no `.local/` directory. The fixture generates private credentials for one project. Bootstrap requires an empty database. Compose assigns the API a free loopback port.

```sh
export COMPOSE_PROJECT_NAME="webhook-$(python3 -c 'import uuid; print(uuid.uuid4().hex[:12])')"
webhook_compose() {
  env -i HOME="$HOME" PATH="$PATH" COMPOSE_DISABLE_ENV_FILE=1 \
    COMPOSE_PROJECT_NAME="$COMPOSE_PROJECT_NAME" docker compose --env-file .local/compose.env "$@"
}
python3 -m scripts.local_fixture &&
  webhook_compose build api &&
  webhook_compose up -d --wait db &&
  webhook_compose run --rm bootstrap &&
  webhook_compose run --rm receiver-init &&
  webhook_compose up -d --wait api &&
  webhook_compose up -d --wait receiver &&
  webhook_compose up -d --wait dispatcher
```

After startup, register an endpoint for Alpha, publish twice and compare receipts.

```sh
API="http://$(webhook_compose port api 8000)"
TENANT=$(python3 -c 'import json; print(json.load(open(".local/config.json"))["tenants"][0]["id"])')
webhook_request() {
  python3 -c 'import json; print("Authorization: Bearer", json.load(open(".local/tokens.json"))["alpha"])' |
    curl -q --noproxy '*' -fsS -H @- -H 'Content-Type: application/json' "$@"
}
webhook_request "$API/v1/endpoints" \
  -d '{"url":"http://receiver:9000/hooks/'"$TENANT"'/orders","event_types":["order_created"]}'
webhook_publish() {
  webhook_request "$API/v1/events" -H 'Idempotency-Key: example-order-1' \
    -d '{"type":"order_created","order_id":101}'
}
RECEIPT=$(webhook_publish)
printf '%s\n' "$RECEIPT"
test "$RECEIPT" = "$(webhook_publish)" && echo "Same receipt"
EVENT=$(printf '%s' "$RECEIPT" | python3 -c 'import json,sys; print(json.load(sys.stdin)["event_id"])')
webhook_request "$API/v1/events/$EVENT"
```

Repeat the last request to see `succeeded` and HTTP 204. Check `webhook_compose logs receiver` for `receiver_arrival` and `receiver_commit`.

The following commands restart the dispatcher, run the tests on a separate PostgreSQL server and stop the project while retaining its volumes.

```sh
webhook_compose stop dispatcher && webhook_compose up -d --wait dispatcher
webhook_compose run --rm tests
webhook_compose --profile tools down
```

To resume, keep the same project name and fixtures and start the services without repeating bootstrap. To enable fair scheduling and circuits, add `SCHEDULING_POLICY=fair CIRCUIT_BREAKER_ENABLED=true` before `docker compose` in the helper and restart the dispatcher.

## Operating limits

- Destinations are restricted to the trusted Compose receiver. Deduplication covers its local transaction while inbox keys are retained. Delivery attempts can repeat, and external side effects have no exactly-once guarantee.
- Wait for the previous dispatcher and its workers to exit before replacement, even after session loss. There is no automatic failover or delivery ordering guarantee. Circuit state resets on restart.
- A claim can be spent before sending. Retry budgets and start deadlines are finite. HTTP timeouts apply to individual operations, so total request duration can be longer.
- Serialized admission and queue scans limit scale. Attempt and inbox history grow without pruning. Local throughput depends on the workload and host.

See [design and failure handling](DESIGN.md) for transaction boundaries, retry policy and defaults, and [experiments](experiments/README.md) for workloads, measurements and earlier results.
