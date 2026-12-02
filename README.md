# Reliable multi-tenant webhook delivery

A backend project that accepts events durably, routes them to subscribed destinations, and delivers signed HTTP requests despite transient failures and dispatcher crashes. PostgreSQL stores both the accepted event and its delivery queue. One dispatcher schedules a bounded HTTP worker pool; an independent receiver simulator demonstrates transactional deduplication and controlled failures.

Built with **Python 3.12, FastAPI, PostgreSQL 17, psycopg, HTTPX, pytest and Docker Compose**. No message broker, frontend or ORM.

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
- Optional endpoint circuit breakers with one recovery probe; dead-letter states and authorized, idempotent manual replay.
- HMAC signatures over identity, timestamp and raw bytes; receiver-side transactional inbox deduplication and one local business mutation per retained delivery identity.
- Delivery/attempt/replay history, JSON operational events and a read-only metrics summary.

## Delivery lifecycle

```mermaid
stateDiagram-v2
    ready --> leased: committed claim
    leased --> succeeded: accepted 2xx result
    leased --> ready: retryable failure / expired lease
    leased --> dead: permanent failure / exhausted budget
    ready --> dead: deadline / exhausted budget
    dead --> ready: authorized manual replay
```

`available_at` schedules retries. Each committed claim consumes a claim budget and increments a lifetime generation. Only a matching generation with an unexpired lease can settle. A run deadline limits new starts; it does not revoke a valid lease or discard its success. Replay keeps the delivery ID, endpoint and payload, increments the run, resets that run's claim count and grants a new deadline. Duplicate HTTP requests remain possible.

## Database design

| Sender table | Purpose |
|---|---|
| `tenants`, `admission_guard` | Persisted quotas/token balances and one transaction serialization point |
| `endpoints`, `subscriptions` | Trusted immutable destination bindings and tenant-scoped exact/wildcard event types |
| `events` | Original payload, hash, acceptance timestamp and unique tenant/idempotency key |
| `deliveries` | One destination per accepted event; queue state, deadline, lease, run and generation |
| `attempts`, `replays` | Claim history and idempotent operator replay receipts |

Composite foreign keys prevent cross-tenant relationships. Partial indexes support ready work, expired leases and outstanding counts. The additive subscription migration backfills `*` without rewriting existing events or receipts. Circuit state is process-local, so it needs no schema migration.

The receiver database contains `inbox` (unique endpoint/delivery identity), `business` (committed effect count), `arrivals` (verified request observations) and `faults` (bounded local test controls).

## Setup

Requires Docker Compose v2 and Python 3 for the fixture/experiment launcher. Application dependencies are pinned in `requirements.txt` and installed by the image build. Run from the repository root:

```sh
python3 -m scripts.local_fixture
python3 -m scripts.phase3_fixture
dc() { docker compose --env-file .local/compose.env --env-file .local/phase3.env "$@"; }
dc build api
dc up -d --wait db
dc run --rm bootstrap       # Fresh EMPTY sender database only; refuses initialized state.
dc run --rm receiver-init   # Additive role/receiver initialization; safe to repeat.
dc up -d --wait api receiver dispatcher
dc run --rm tests
dc ps
```

API documentation: <http://localhost:8000/docs>. Stop while retaining data with `dc --profile tools down`. Local fixture credentials are deliberately local-only; `.local/` is ignored and must not be deployed. The API and dispatcher use a restricted sender role; the receiver and SELECT-only observer have independent roles. Existing fixture credentials, bindings and quotas are preserved on repeated initialization.

For an **existing pre-subscription database**, stop writers and apply the migration once instead of rerunning bootstrap:

```sh
dc stop api dispatcher receiver
dc build api
dc up -d --wait db
dc exec -T db psql -U sender -d sender -v ON_ERROR_STOP=1 < sql/migrate_subscriptions.sql
dc run --rm receiver-init
dc up -d --wait api receiver dispatcher
```

Fresh databases already contain subscriptions. Reapplying the migration fails without changing data. Keep services stopped if migration fails. Do not delete an existing volume to upgrade it.

Individual process commands, already wired into Compose, are:

```sh
dc up -d --wait api          # uvicorn app.api:create_app --factory
dc up -d --wait receiver     # uvicorn receiver.app:create_app --factory
dc up -d dispatcher         # python -m app.dispatcher
dc exec -T api python -m app.metrics
```

Enable circuits and fair scheduling by recreating the dispatcher with explicit settings:

```sh
CIRCUIT_BREAKER_ENABLED=true CIRCUIT_BREAKER_FAILURE_THRESHOLD=3 \
CIRCUIT_BREAKER_COOLDOWN_SECONDS=2 SCHEDULING_POLICY=fair dc up -d dispatcher
```

| Setting | Default |
|---|---|
| `WORKERS` / `TENANT_CONCURRENCY` / `ENDPOINT_CONCURRENCY` | 8 / 4 / 2 |
| `SCHEDULING_POLICY` | `fifo` (`fair` also supported) |
| `CIRCUIT_BREAKER_ENABLED` / failure threshold / cooldown | false / 5 / 30 seconds |
| Tenant token refill / burst / backlog / endpoint cap | 10/s / 20 / 500 / 8 |
| `GLOBAL_CAP` | 2,000 outstanding deliveries |
| `LEASE_SECONDS` / `MAX_CLAIMS` / `DELIVERY_LIFETIME` | 30 seconds / 5 per run / 600 seconds |
| `RETRY_BASE` / `RETRY_CAP` / `POLL_INTERVAL` | 1 / 60 / 0.1 seconds |
| `REPLAY_MAX_AGE` | 604,800 seconds from original creation |

Tenant quotas are persisted: editing fixture JSON does not modify installed tenants. HTTP connect/read/write/pool timeouts are 2/5/5/1 seconds. API payloads are bounded at 65,536 bytes, with a five-second body-read timeout. See [DESIGN.md](DESIGN.md) for transaction and failure semantics.

## Five-minute demonstration

This command creates a separate random Compose project with no host ports, runs the suite and existing subscription/circuit demonstrations, and removes only its own databases and volume. It needs no prior local setup; image download/build time is additional.

```sh
python3 experiments/run.py --experiment verification --output experiments/results/my-demo
cat experiments/results/my-demo/subscriptions.txt
cat experiments/results/my-demo/circuits-demo.txt
```

The subscription demonstration registers the following destinations, publishes each event twice, and checks stable receipts and actual SQL destination rows:

| Event | Destinations |
|---|---|
| `order.created` | primary, backup, audit |
| `payment.completed` | primary, audit |
| `order.cancelled` | backup, audit |
| `customer.updated` | audit |

Primary subscribes to `order.created` and `payment.completed`; backup to `order.created` and `order.cancelled`; audit to `*`. The circuit demonstration prints ready/leased/succeeded snapshots, injects retryable 503s, shows healthy tenant progress during OPEN, restores the receiver, observes one probe and drains all 12 deliveries.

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

`GET /v1/deliveries/{id}` exposes state and paginated attempts/replays. Replay is `POST /v1/deliveries/{id}/replay` with tenant authentication, `X-Operator-Token`, and `{"expected_run":1,"reason":"investigate"}`. It requires a dead delivery within the replay age limit and costs one token/slot. Repeating an accepted replay returns the same audit receipt.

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

Executed on an Apple M4 (10 logical CPUs, 16 GiB RAM), with lab/database container limits of 4/2 CPUs and 2/1 GiB, Python 3.12.12 and PostgreSQL 17.7. Database fsync, synchronous commit, full-page writes and checksums were enabled. Three paired comparative trials used 1,000 healthy and 2,000 noisy deliveries per arm, identical seeds within each pair and alternating arm order.

| Experiment | Actual benchmark observation |
|---|---|
| Dispatcher SIGKILL | Same delivery ID, generation 1 → 2; **1.974 s** restart-to-success; 2 arrivals, 1 effect |
| Lost response | Actual 6 s post-commit delay exceeded the 5 s read timeout; timeout → success, 2 arrivals, 1 inbox/effect |
| FIFO → fair | Beta median trial p95 **20.783 → 10.398 s**; paired reduction median **50.0%**, range 45.7–50.7% |
| Backpressure | Estimated saturated capacity **55.43/s**; 478 accepted, 185 global-backlog rejections; peak backlog **30/30**, workers **4/4**; all accepted work succeeded |
| Circuit disabled → enabled | Median outage arrivals **240 → 11**; paired reduction median **95.4%**; healthy median p95 **45.883 → 4.458 s** |

Trade-offs remain visible: Alpha's scheduling median p95 rose **19.884 → 21.170 s** under fair scheduling. Healthy-only Beta p95 was **3.345 s**. Circuits delayed the first successful response after recovery from a median **0.208 → 1.655 s**. Overload recovery accepted all normal-rate offers; the separate token-bucket probe rejected four excess requests and accepted another after refill. No generator offers were missed in the benchmark overload run.

All **40,483 measured cohort deliveries** in the benchmark succeeded; none were dead or unresolved. The final suite passed **252 tests**, with zero failures/skips. These observations describe these local workloads, not production capacity or universal benefits.

See [individual trials, median/range and stage rates](experiments/results/benchmark/SUMMARY.md), [crash timeline](experiments/results/benchmark/crash.json), [lost-response timeline](experiments/results/benchmark/duplicate.json), [representative raw delivery CSV](experiments/results/benchmark/scheduling-0-fifo.csv.gz) and [overload observations](experiments/results/benchmark/overload.json).

## Design limitations

- One active dispatcher; a database advisory lock prevents a second instance. There is no distributed scheduler coordination or guaranteed delivery ordering.
- PostgreSQL serves as storage and queue; serialized admission and SQL scheduling are deliberate simplicity trade-offs.
- Retries and run deadlines are finite. Claims can be consumed before a request is sent. Recovery can produce duplicate HTTP requests.
- Receiver deduplication prevents duplicate **local committed effects** for retained identities; it is not universal end-to-end exactly-once delivery.
- Circuit state disappears on dispatcher restart. Cooldowns delay recovery detection; a circuit cannot guarantee endpoint availability or prevent every cascading failure.
- Trusted preconfigured aliases only; no arbitrary URL registration. Subscriptions and endpoint bindings are immutable.
- HTTP phase timeouts are not total wall-clock deadlines against a trickling peer. Expired local calls retain worker capacity until their futures finish.
- History and receiver deduplication records are retained without a production retention mechanism. Cleanup would need to account for replay age and late in-flight requests.
- Measurements are from a local Docker environment, not a production deployment or throughput guarantee.

[DESIGN.md](DESIGN.md) includes invariants and a concise code-reading guide. [The audit](experiments/AUDIT.md) maps correctness claims to executed checks.
