# Reliable multi-tenant webhook delivery

A publisher can lose a receipt. A dispatcher can die after the receiver commits. Even when every process is up, a tenant or an endpoint can monopolize the service. This local system separates six problems so each decision can be tested on its own.

| Failure | Design decision |
|---|---|
| Retrying a publication creates duplicate or partial fan-out | One transaction freezes the tenant's key, exact payload, matching destinations and token debit. |
| A worker disappears between claim and acknowledgement | Commit a numbered lease before HTTP. Recover expired attempts with the same delivery ID. |
| A burst puts another tenant at the back of the queue | Optional round-robin gives eligible tenants turns at newly free slots. |
| New work arrives faster than the queue drains | Count outstanding destinations before admission. Limit event rate separately. |
| A slow but responsive endpoint occupies the workers | Cap pending futures per tenant and per endpoint, even after lease expiry. |
| An unavailable endpoint attracts repeated failures | A local circuit pauses claims, drains old work and permits one recovery probe at a time. |

```mermaid
flowchart LR
    P[Publisher] -->|Bearer token and key| A[FastAPI]
    A -->|Create, publish, read status| Q[(Sender PostgreSQL)]
    D[One scheduler] <-->|Claim and settle| Q
    D -->|Submit| W[ThreadPoolExecutor]
    W -->|Result| D
    W -->|Signed HTTPX POST| R[Cooperating FastAPI receiver]
    R --> I[(Receiver PostgreSQL database)]
```

## Follow one event

1. **Create** an endpoint with `POST /v1/endpoints`. The bearer token selects the tenant. Only that tenant's local receiver path is valid. Subscriptions are immutable.
2. **Publish** a JSON object with a `type` and an `Idempotency-Key` to `POST /v1/events`. A 202 receipt lists the event and its delivery IDs. If the reply is lost, retry with the **same tenant, key and bytes**. Even whitespace matters. An accepted key with different valid bytes returns 409.
3. **Check** `GET /v1/events/{event_id}` for all destinations or `GET /v1/deliveries/{delivery_id}` for one delivery’s timestamps and last outcome. Both report the latest claim count and HTTP status when available. Foreign and unknown IDs return 404.

Endpoint creation and publication contend on one PostgreSQL row. This keeps routing and quota decisions consistent across tenants at the cost of serializing writes. A duplicate returns the original receipt before quota checks. No match gives 422. Tenant limits give 429, global backlog or saturation 503.

A dedicated session holds the scheduler advisory lock. FIFO and fair selection both skip blocked destinations and active delivery IDs. Only the scheduler updates existing queue rows. Synchronous HTTPX workers perform at most one send per attempt outside SQL transactions. Expiry can return a delivery to the queue or mark it dead. A pending future still occupies a slot and blocks another local attempt for that ID until removal.

The receiver checks the HMAC over the path, identities, timestamp and original bytes. It records verified arrivals separately, then commits the unique inbox key and business mutation together. Losing a reply can produce two arrivals and one local effect. See [transaction and failure cases](DESIGN.md).

## What the local runs showed

Campaign **`phase09-XOefOlkH`** at `aafde80e8f2d4ebc0af7f85cc37039a3bbebb2b3`. Each comparison shows medians of three matched trials with alternating order. Latency is acceptance to success. The crash and ingestion rows describe individual checks. Evidence names refer to the external `benchmark-repeat/` directory.

| Problem | Observation | Cost or boundary | Evidence |
|---|---|---|---|
| Atomic fan-out | Two concurrent identical publishes returned one receipt, two destinations and one debit. Both injected failures rolled back. | One shared guard serializes publishers. | `ingestion.jsonl` |
| Crash recovery | After SIGKILL, the same delivery was reclaimed 34 ms after expiry. Two verified arrivals produced one local effect. | A separate one-claim case ended dead after the effect committed. | `crash.raw.json.gz`, `dead-with-effect.json` |
| Tenant fairness | FIFO → fair lowered Beta’s success p95 from **3.05 to 1.50 s**. | Alpha’s paired p95 change ranged from −40 to +55 ms. | `pairs.json` → scheduling |
| Overload | Backlog limits reduced the median sampled peak from **193 to 18** outstanding deliveries. | Median accepted offers fell from 637 to 456. No generator misses. | `pairs.json` → overload |
| Slow destinations | Lowering just the tenant cap cut Beta p95 from 2.99 to 1.15 s. Lowering just the endpoint cap cut a healthy sibling’s p95 from 3.00 to 1.15 s. | With the endpoint cap, total throughput fell from 139.8 to 34.6 successes/s. | `pairs.json` → tenant, endpoint |
| Unavailable destination | Enabling the breaker reduced verified outage 503s from **176 to 13** and healthy p95 from 4.43 to 1.03 s. | Median recovery detection lag rose from 0.163 to 1.016 s. | `pairs.json` → circuits |

The first benchmark attempt timed out waiting for dispatcher exit after an overload arm drained. The table uses only the complete, unchanged rerun. [Methods, paired differences, checksums and the excluded attempt](experiments/README.md) explain the evidence. Both older campaigns in `experiments/results/` used dirty checkouts and different workloads.

## Run locally

Use a fresh checkout with **no existing `.local/`**, Docker Compose v2 or later, host Python 3.9+ and curl. Use one shell at the repository root. The image installs the pinned Python 3.12 dependencies. Keep the generated files private. The API gets a free loopback port.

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

Continue only after successful startup. Bootstrap requires empty storage. A new fixture belongs to one project. Never point it at an installed database.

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

Repeat the last command to see `succeeded` and HTTP 204. Check `webhook_compose logs receiver` for `receiver_arrival` and `receiver_commit`. The receipt itself only confirms acceptance.

```sh
webhook_compose stop dispatcher && webhook_compose up -d --wait dispatcher
webhook_compose run --rm tests
webhook_compose --profile tools down
```

The test service uses a separate PostgreSQL server on an internal network. The last command stops this project and retains its storage. For a retained install, keep the same project name and fixtures and start the services again without bootstrap. To try fair selection and circuits, add `SCHEDULING_POLICY=fair CIRCUIT_BREAKER_ENABLED=true` before `docker compose` inside the helper, then repeat the dispatcher stop and start line. [Evaluation commands and definitions](experiments/README.md) use independent projects.

## Limits

- Trusted Compose destinations only. There is no public URL support. The local receiver needs retained inbox keys for deduplication. External side effects and exactly-once delivery are outside this contract.
- Wait for the previous dispatcher and its workers to exit before replacement, even after session loss. There is no automatic failover. Fairness cannot preempt a running request or guarantee ordering.
- Claims can be spent before sending. Retry budgets and deadlines are finite. A dead delivery may already have taken effect. HTTP phase timeouts do not bound total wall time.
- Serialized admission and queue scans limit scale. Caps can strand capacity. Circuits reset on restart. Attempt and inbox history grow without pruning. Local measurements provide no throughput guarantee.
