# Reliable multi-tenant webhook delivery

A webhook service that accepts events durably, routes them to subscribed destinations, and retries signed HTTP deliveries after transient failures or dispatcher crashes. PostgreSQL stores events and the delivery queue. One dispatcher schedules a bounded HTTP worker pool; a separate receiver demonstrates transactional deduplication and controlled failures.

Built with Python 3.12, FastAPI, PostgreSQL 17, psycopg, HTTPX, pytest and Docker Compose. No message broker or ORM.

## Architecture

```mermaid
flowchart LR
    T[Tenant applications] -->|Bearer token + idempotency key| A[FastAPI ingestion]
    subgraph Delivery service
        A -->|Atomic event + matched deliveries| DB[(PostgreSQL durable queue)]
        DB <--> D[Single dispatcher\nFIFO or round-robin]
        D --> W[Bounded HTTP worker pool]
        W -->|Result + generation fence| D
    end
    W -->|HMAC-signed HTTP| R[Destination receivers]
    subgraph Independent local simulator
        R --> I[(Receiver PostgreSQL database\ninbox + business effects)]
        F[Authenticated fault controls] --> R
    end
```

The receiver is a cooperating example application, not part of the sender's delivery guarantee. It has separate database credentials and never reads sender tables.

## Core functionality

- Tenant authentication, tenant-scoped reads and publishing idempotency; exact accepted payload bytes are retained.
- Immutable event-type subscriptions and selective, transactional fan-out. A duplicate publication returns its original frozen receipt.
- Durable queue, atomic leases, generation fencing, crash recovery, bounded retries, full-jitter exponential backoff and `Retry-After` support.
- FIFO or tenant round-robin scheduling; bounded global, tenant and endpoint concurrency; token bucket rate limits and atomic backlog admission.
- Optional endpoint circuit breakers with one recovery probe.
- HMAC signatures over identity, timestamp and raw bytes; receiver-side transactional inbox deduplication and one local business mutation per retained delivery identity.
- Tenant-scoped event and delivery status, JSON operational events and a read-only metrics summary.

## Delivery lifecycle

```mermaid
stateDiagram-v2
    ready --> leased: committed claim
    leased --> succeeded: accepted 2xx result
    leased --> ready: retryable failure / expired lease
    leased --> dead: permanent failure / exhausted budget
    ready --> dead: deadline / exhausted budget
```

`available_at` schedules automatic retries with the same delivery ID and payload. Each committed claim counts toward the delivery limit and increments the generation. Settlement requires that generation and an unexpired lease. The delivery deadline limits new starts without discarding success under a valid lease. Both `succeeded` and `dead` are final. Duplicate HTTP requests remain possible.

## Database design

| Sender table | Purpose |
|---|---|
| `tenants`, `admission_guard` | Persisted quotas/token balances and one transaction serialization point |
| `endpoints`, `subscriptions` | Trusted immutable destination bindings and tenant-scoped exact/wildcard event types |
| `events` | Original payload, hash, acceptance timestamp and unique tenant/idempotency key |
| `deliveries` | Queue state, deadline, lease, claim count and generation for each matched destination |
| `attempts` | One row per committed claim, including its lease and eventual outcome |

Composite foreign keys prevent cross-tenant relationships. Partial indexes support ready work, expired leases and outstanding counts. Circuit state is process-local.

The receiver database contains `inbox` (unique endpoint/delivery identity), `business` (committed effect count), `arrivals` (verified request observations) and `faults` (bounded local test controls).

## Setup

Run these commands from the repository root with Docker Compose v2 or later and Python 3. The image installs the dependencies pinned in `requirements.txt`. Start from a fresh checkout without a `.local/` directory and with loopback port 8000 free. This schema requires new databases. Keep existing fixtures and volumes intact.

```sh
export COMPOSE_PROJECT_NAME="webhook-$(python3 -c 'import uuid; print(uuid.uuid4().hex[:12])')"
python3 -m scripts.local_fixture
python3 -m scripts.phase3_fixture
webhook_compose() { docker compose --env-file .local/compose.env --env-file .local/phase3.env "$@"; }
webhook_compose build api
webhook_compose up -d --wait db
webhook_compose run --rm bootstrap       # Refuses a populated sender database
webhook_compose run --rm receiver-init   # Safe to repeat
webhook_compose up -d --wait api receiver dispatcher
webhook_compose ps
```

Open the [API documentation](http://localhost:8000/docs). Keep the same shell and project name for the following commands. Stop while retaining data with `webhook_compose --profile tools down`. The API and dispatcher use a restricted sender role. The receiver has its own database and runtime role. Keep the ignored `.local/` credentials local to this setup.

Use the API container to read the current queue summary.

```sh
webhook_compose exec -T api python -m app.metrics
```

Recreate the dispatcher to enable circuits and fair scheduling.

```sh
CIRCUIT_BREAKER_ENABLED=true CIRCUIT_BREAKER_FAILURE_THRESHOLD=3 \
CIRCUIT_BREAKER_COOLDOWN_SECONDS=2 SCHEDULING_POLICY=fair webhook_compose up -d dispatcher
```

| Setting | Default |
|---|---|
| `WORKERS` / `TENANT_CONCURRENCY` / `ENDPOINT_CONCURRENCY` | 8 / 4 / 2 |
| `SCHEDULING_POLICY` | `fifo` (`fair` also supported) |
| `CIRCUIT_BREAKER_ENABLED` / failure threshold / cooldown | false / 5 / 30 seconds |
| Tenant token refill / burst / backlog / endpoint cap | 10/s / 20 / 500 / 8 |
| `GLOBAL_CAP` | 2,000 outstanding deliveries |
| `LEASE_SECONDS` / `MAX_CLAIMS` / `DELIVERY_LIFETIME` | 30 seconds / 5 per delivery / 600 seconds |
| `RETRY_BASE` / `RETRY_CAP` / `POLL_INTERVAL` | 1 / 60 / 0.1 seconds |

Tenant quotas are persisted: editing fixture JSON does not modify installed tenants. HTTP connect/read/write/pool timeouts are 2/5/5/1 seconds. API payloads are bounded at 65,536 bytes, with a five-second body-read timeout. See [DESIGN.md](DESIGN.md) for transaction and failure semantics.

## Tests and demonstrations

After local setup, run the full suite against a separate PostgreSQL test server and volume.

```sh
webhook_compose run --rm tests
```

For a self-contained check, the verification runner creates a random Compose project with no host ports, runs the full suite and the subscription demonstration, then removes its databases and volume. No prior setup is needed.

```sh
python3 experiments/run.py --experiment verification --output experiments/results/my-verification
cat experiments/results/my-verification/tests.txt
cat experiments/results/my-verification/subscriptions.txt
```

The subscription demonstration publishes each event twice and verifies stable receipts and SQL destination rows:

| Event | Destinations |
|---|---|
| `order.created` | primary, backup, audit |
| `payment.completed` | primary, audit |
| `order.cancelled` | backup, audit |
| `customer.updated` | audit |

Primary subscribes to `order.created` and `payment.completed`, backup to `order.created` and `order.cancelled`, and audit to `*`. Use `--experiment circuits` to compare real HTTP traffic during an outage with the breaker enabled and disabled.

## API usage

For manual exploration on a fresh local installation:

```sh
TOKEN=$(python3 -c 'import json; print(json.load(open(".local/secrets.json"))["alpha_token"])')
curl -sS http://localhost:8000/v1/endpoints -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"alias":"primary","event_types":["order.created","payment.completed"]}'
curl -sS http://localhost:8000/v1/events -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: example-order-1' \
  -d '{"type":"order.created","order_id":101}'
# Copy event_id from the receipt:
curl -sS "http://localhost:8000/v1/events/<event_id>" -H "Authorization: Bearer $TOKEN"
```

Registration is immutable: use the isolated demo if an alias was previously registered with different subscriptions. Omitted `event_types` means `*`; publishing without `type` reaches wildcard destinations only. A publication matching no endpoint returns atomic 422 `no_matching_endpoints`. An accepted key with changed bytes returns 409. Backlog and token rejections use 429/503 with cause-specific `detail.reason`; they create no partial event or delivery set.

`GET /v1/events/{event_id}` returns current destination states. `GET /v1/deliveries/{delivery_id}` returns the delivery, event and endpoint IDs, state, claim count, timestamps and last decision. Each request reads one database snapshot. Both routes return 404 for unknown IDs and IDs belonging to another tenant.

## Experiments and measured results

```sh
# Quick: three paired trials, 60 healthy + 180 noisy deliveries per comparative arm.
python3 experiments/run.py --mode quick --output experiments/results/my-quick
# Benchmark: three paired trials, 1,000 healthy + 2,000 noisy deliveries per arm.
python3 experiments/run.py --mode benchmark --output experiments/results/my-benchmark
# Individual experiment; choices: crash, duplicate, scheduling, overload, circuits, verification.
python3 experiments/run.py --experiment crash --output experiments/results/my-crash
```

Outputs must be new directories. `--seed`, `--trials`, `--healthy`, `--noisy`, `--stage-seconds` and `--outage-seconds` configure bounded workloads. See [experiment methodology](experiments/README.md) for definitions, limitations, raw evidence and reproduction details.

The archived benchmark ran on an Apple M4 (10 logical CPUs, 16 GiB RAM), with lab/database container limits of 4/2 CPUs and 2/1 GiB, Python 3.12.12 and PostgreSQL 17.7. Database fsync, synchronous commit, full-page writes and checksums were enabled. Three paired comparative trials used 1,000 healthy and 2,000 noisy deliveries per arm, identical seeds within each pair and alternating arm order.

| Experiment | Actual benchmark observation |
|---|---|
| Dispatcher SIGKILL | Same delivery ID, generation 1 → 2; **1.974 s** restart-to-success; 2 arrivals, 1 effect |
| Lost response | Actual 6 s post-commit delay exceeded the 5 s read timeout; timeout → success, 2 arrivals, 1 inbox/effect |
| FIFO → fair | Beta median trial p95 **20.783 → 10.398 s**; paired reduction median **50.0%**, range 45.7–50.7% |
| Backpressure | Estimated saturated capacity **55.43/s**; 478 accepted, 185 global-backlog rejections; peak backlog **30/30**, workers **4/4**; all accepted work succeeded |
| Circuit disabled → enabled | Median outage arrivals **240 → 11**; paired reduction median **95.4%**; healthy median p95 **45.883 → 4.458 s** |

Trade-offs remain visible: Alpha's scheduling median p95 rose **19.884 → 21.170 s** under fair scheduling. Healthy-only Beta p95 was **3.345 s**. Circuits delayed the first successful response after recovery from a median **0.208 → 1.655 s**. Overload recovery accepted all normal-rate offers; the separate token-bucket probe rejected four excess requests and accepted another after refill. No generator offers were missed in the benchmark overload run.

All **40,483 measured cohort deliveries** in the archived benchmark succeeded. These observations describe the original local workloads.

See [individual trials, median/range and stage rates](experiments/results/benchmark/SUMMARY.md), [crash timeline](experiments/results/benchmark/crash.json), [lost-response timeline](experiments/results/benchmark/duplicate.json), [representative raw delivery CSV](experiments/results/benchmark/scheduling-0-fifo.csv.gz) and [overload observations](experiments/results/benchmark/overload.json).

## Design limitations

- One active dispatcher; a database advisory lock prevents a second instance. There is no distributed scheduler coordination or guaranteed delivery ordering.
- PostgreSQL serves as storage and queue; serialized admission and SQL scheduling are deliberate simplicity trade-offs.
- Retries and delivery deadlines are finite. Claims can be consumed before a request is sent. Recovery can produce duplicate HTTP requests.
- Receiver deduplication prevents duplicate **local committed effects** for retained identities; it is not universal end-to-end exactly-once delivery.
- Circuit state disappears on dispatcher restart. Cooldowns delay recovery detection; a circuit cannot guarantee endpoint availability or prevent every cascading failure.
- Trusted preconfigured aliases only; no arbitrary URL registration. Subscriptions and endpoint bindings are immutable.
- HTTP phase timeouts are not total wall-clock deadlines against a trickling peer. Expired local calls retain worker capacity until their futures finish.
- Attempt and receiver deduplication records are retained indefinitely. Cleanup would need to account for late in-flight requests.
- Measurements are from a local Docker environment, not a production deployment or throughput guarantee.

[DESIGN.md](DESIGN.md) explains transaction protocols and invariants. [The audit](experiments/AUDIT.md) maps correctness claims to executed checks.
