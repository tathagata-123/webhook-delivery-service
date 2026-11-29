# Webhook delivery service — Phase 2

A multi-tenant FastAPI receipt API and synchronous webhook dispatcher backed by PostgreSQL. Events freeze their destination set; a separately started scheduler claims, signs, sends, settles and recovers deliveries. Phase 1 receipts and tenant boundaries are preserved. Manual replay and the full independent receiver simulator are not implemented.

## Run locally

Requirements: Docker with Compose v2, and Python 3 to generate the local fixture. The application image pins Python **3.12.12**; PostgreSQL is **17.7**. All Python dependencies, including transitive dependencies, are pinned in `requirements.txt`.

```sh
python3 scripts/local_fixture.py
docker compose --env-file .local/compose.env build api
docker compose --env-file .local/compose.env up -d --wait db
docker compose --env-file .local/compose.env run --rm bootstrap
docker compose --env-file .local/compose.env up -d --wait api
docker compose --env-file .local/compose.env run --rm tests
docker compose --env-file .local/compose.env run --rm demo

# Phase 2: fixture and a fresh-event lifecycle demonstration
docker compose --env-file .local/compose.env up -d --wait receiver
docker compose --env-file .local/compose.env stop dispatcher
docker compose --env-file .local/compose.env run --rm delivery-demo
docker compose --env-file .local/compose.env up -d dispatcher
docker compose --env-file .local/compose.env logs --tail=20 dispatcher receiver
```

Bootstrap only works on an empty database; repeating it exits with a clear message and leaves the database unchanged. On an existing Phase 1 installation, omit bootstrap. No SQL migration or fixture regeneration is needed. Existing deadlines and bindings are retained; newly accepted events use a 600-second start horizon (Phase 1 used 86,400 seconds). The historical `webhook-phase1` project/image names intentionally remain unchanged so Compose reuses the initialized volumes. Compose owns named project volumes and never resets them. To stop while preserving data:

```sh
docker compose --env-file .local/compose.env --profile tools down
```

Tests start a separate PostgreSQL server (`test-db`, separate volume). Each pytest run creates a random `webhook_test_<uuid>` database, initializes it, and drops **only that database** on exit. Test cases clear tables only inside that disposable database. A failed/interrupted run can leave its random database behind; no broad cleanup is performed. No PostgreSQL port is exposed on the host.

## Demonstrate the REST API

Open **http://localhost:8000/docs** for Swagger UI; `/openapi.json` is also available. Use **Authorize** with `alpha_token` or `beta_token` from the local `.local/secrets.json` file. Enter the token without a `Bearer ` prefix in Swagger. Avoid displaying credentials in recordings or logs.

1. `POST /v1/endpoints` with `{"alias":"primary"}`, then `{"alias":"backup"}`.
2. `POST /v1/events` with `Idempotency-Key: your-unique-key` and an object body.
3. Submit the same key and **exact same bytes** again. Both responses are 202 with identical receipts.
4. Query the event ID, then one delivery ID.

The scripted demo performs these steps, checks the persisted raw bytes and two delivery rows, and prints no credentials. It uses the reserved key `phase1-demo` and is repeatable. Run it before activating the third `audit` alias for alpha so its new event has exactly two destinations.

| Route | Meaning |
| --- | --- |
| `POST /v1/endpoints` | Activate a trusted alias; 201 new, 200 repeat; at most 8 per tenant |
| `POST /v1/events` | Accept an event atomically; stable 202 receipt; 409 if the key's bytes differ |
| `GET /v1/events/{id}` | Frozen destination membership with current delivery states |
| `GET /v1/deliveries/{id}` | Run, deadline, last result, attempts and replay audit |
| `GET /healthz` | Public process liveness |
| `GET /readyz` | Public database/schema readiness |

Every `/v1` route requires tenant bearer credentials. Tenant identity comes only from credentials. Foreign and unknown UUIDs return the same 404. Delivery history uses `limit=20` (1–100), `after_generation=0` and `after_run=0`; follow `next_generation` and `next_from_run` separately. Attempts now contain durable claim and settlement history. Replay history remains empty except in test fixtures.

Event bodies must be UTF-8 JSON objects, at most 65,536 raw bytes; the same streaming bound applies to endpoint registration. Missing or understated Content-Length cannot bypass the bound. A declared length above the cap is rejected immediately. Body reading has a five-second timeout. Keys are 1–128 printable non-space ASCII characters. JSON whitespace and member order matter for duplicates. Receipt fields are event ID, acceptance time, and ordered delivery ID/endpoint ID/alias records; they contain no mutable state.

## Admission and transient errors

Each tenant starts with burst 10, refill rate 2 tokens/second, backlog cap 100 and endpoint cap 8. Global backlog cap is 1,000. A new event costs **one token** regardless of destination count. Ready (including delayed) and leased deliveries consume capacity. Repeated accepted keys bypass quotas and destination selection.

Errors use `{"detail":{"reason":"..."}}`. Admission errors include `Retry-After` in whole seconds; it is a retry hint, not a reservation. Use the same key and bytes when retrying an uncertain publish.

| HTTP | Reason | Report as |
| --- | --- | --- |
| 429 | `tenant_rate`, `tenant_backlog`, `endpoint_cap` | Tenant quota rejection |
| 503 | `global_backlog` | Global durable backlog limit |
| 503 | `server_saturated` | API concurrency saturation |
| 503 | `pool_busy`, `guard_busy`, `database_timeout`, `database_unavailable` | Transient infrastructure contention/failure |
| 422 | `no_endpoints`, `unknown_alias`, invalid input | Configuration/validation rejection |

There are at most 16 in-flight application requests and 4 database connections per API process. Checkout waits at most 0.5 seconds, database lock waits 500 ms, statements 3 seconds, and idle transactions 5 seconds. Capacity hints are one second; token hints use the calculated refill deficit. Defaults live in `app/settings.py`; the tenant roster and quotas are seeded from trusted config. Run exactly one API process.

## Local credentials and trusted destinations

`local_fixture.py` deterministically generates **public demo credentials**, never production secrets, in `.local/` with private file permissions. The directory is ignored by Git and excluded from the image. The fixture refuses to overwrite changed files. It provides two distinct tenant credentials, a separate operator credential reserved for later replay, a database password, and six signing secrets. Config contains credential hashes and secret references; actual values reside in `secrets.json`/`compose.env`. Operators cannot use their credentials as tenants.

Each tenant has three trusted bindings: `primary`, `backup`, `audit`, with deterministic endpoint UUIDs and full URLs under `http://receiver:9000/<tenant>/<alias>`. Registration accepts **only** an alias. Bindings are immutable after activation, including across configuration changes. The opt-in `receiver` service is a small HTTP signature-checking fixture on the Compose network. It returns 204 after a 0.3-second delay so the leased state is observable. It has no deduplication or business-effect store and is not the later receiver simulator. Nonlocal configuration requires HTTPS. Demo configuration requires explicit `LOCAL_DEMO=1`; the API host port binds to loopback. Do not deploy this fixture. Supply private credentials/config and TLS for a real deployment. Delivery uses TLS verification for external HTTPS, with redirects and transport retries disabled.

Study `DESIGN.md`, then `sql/sender.sql`, `settings.py`, `db.py`, `intake.py`, `policy.py`, `queue_store.py`, `signing.py`, `worker.py`, `dispatcher.py`, `api.py`, demo scripts and tests. SQL and runtime transaction boundaries are explicit. No ORM, job broker, worker framework or frontend is used.

## Dispatcher operation

Run one dispatcher per database. A second instance exits with an explicit advisory-lock refusal. The dedicated connection is never pooled or reconnected. On connection loss the process stops claims, observes outstanding futures and exits; restart it to reacquire the lock. Startup waits for **all** inherited leases to clear through the bounded recovery sweep before claiming any work. The standard executor has at most W submitted futures, including expired calls still running.

| Setting | Default | Configuration |
| --- | --- | --- |
| HTTP workers W | 4 | `WORKERS` environment variable |
| Per-tenant running calls | 2 | `TENANT_CONCURRENCY` |
| Per-endpoint running calls | 1 | `ENDPOINT_CONCURRENCY` |
| Lease | 30 seconds | `Settings.lease_seconds` |
| Claims per run | 5 | `Settings.max_claims` |
| Start horizon for new events | 600 seconds | `Settings.delivery_lifetime` |
| Full-jitter base / cap | 1 / 60 seconds | `Settings.retry_base` / `retry_cap` |
| Idle poll / sweep bound | 0.1 seconds / 100 rows | `Settings.poll_interval` / `sweep_limit` |
| HTTP connect/read/write/pool | 2 / 5 / 5 / 1 seconds | Explicit in `worker.make_client` |

For example, `WORKERS=8 TENANT_CONCURRENCY=3 ENDPOINT_CONCURRENCY=2 docker compose --env-file .local/compose.env up -d dispatcher` configures the concurrency limits. Other policy defaults live in the immutable Settings record; tests shorten them with `dataclasses.replace`. A policy change applies on restart; existing absolute deadlines are never rewritten. Secret values are UTF-8 strings loaded from `SECRETS_PATH` (Compose mounts `/service/.local/secrets.json`), keyed by the endpoint's stored secret reference.

FIFO means the oldest `(available_at,id)` **after** excluding saturated tenants/endpoints and locally active delivery IDs. It is not round-robin. Delayed retries remain ready with a future `available_at`; no worker sleeps for a retry. Terminal rows release admission capacity. This does not implement exactly-once receiver effects: even a dead delivery can have caused an effect if the reply was lost or arrived after its lease expired.

HTTP phase timeouts are not a hard total request deadline. Slow progress can keep a call alive beyond its lease; it continues to occupy its local slot until the future actually completes. `SIGTERM`/`SIGINT` stop new claims and drain running workers. Compose allows 40 seconds before hard termination; leases reconcile unfinished claims on restart. A lost DB connection cannot cancel a receiver's work. See the lifecycle contract in DESIGN.md.

The delivery demo must run with the standalone dispatcher stopped because it takes the same advisory lock. It publishes a unique new key, checks ready before starting its embedded **same dispatcher implementation**, observes leased while the fixture delays headers, verifies succeeded/204 and closed attempts through the tenant API, then resubmits the exact bytes to check the original receipt. It neither resets data nor edits deadlines. Start the standalone dispatcher again afterward.

## Source map

| File | Responsibility |
| --- | --- |
| `app/settings.py` | Trusted bindings, API settings and validated dispatcher defaults/concurrency environment |
| `app/db.py` | Existing bounded API connection pool |
| `app/intake.py` | Existing guard-serialized registration and atomic admission/receipt |
| `app/api.py` | Existing authentication, bounded input and tenant status APIs |
| `app/policy.py` | Bounded HTTP outcomes, Retry-After parsing, full jitter and run-budget decisions |
| `app/queue_store.py` | Existing receipt/status reads plus immutable claims, fenced settlement and bounded recovery |
| `app/signing.py` | Standard-library versioned HMAC over exact stored bytes |
| `app/worker.py` | Shared sync HTTPX client and one headers-only HTTP attempt |
| `app/dispatcher.py` | Dedicated advisory-lock session, FIFO/cap accounting, scheduling and shutdown |
| `sql/sender.sql` | Unchanged Phase 1 schema, checks, tenant foreign keys and indexes |
| `scripts/bootstrap.py`, `scripts/local_fixture.py` | Existing safe initialization and public local configuration |
| `scripts/demo.py` | Existing idempotent Phase 1 receipt demonstration |
| `scripts/http_fixture.py` | Isolated local signature verifier and 204 response |
| `scripts/delivery_demo.py` | Fresh-event ready → leased → succeeded demonstration and audit checks |
| `tests/conftest.py` | Existing per-run disposable PostgreSQL database, service and tenant fixtures |
| `tests/test_api.py`, `test_intake.py`, `test_schema.py` | Unchanged Phase 1 acceptance checks |
| `tests/test_policy.py`, `test_worker.py` | Retry/signature vectors, HTTP classifications and real socket smoke |
| `tests/test_queue.py`, `test_dispatcher.py` | PostgreSQL races/fencing/recovery and scheduler/error/cap tests |
| `compose.yaml`, `Dockerfile` | Preserved project/volumes/image pins; separate API, dispatcher and opt-in tools |

Run subsets with the same isolated test service, for example:

```sh
docker compose --env-file .local/compose.env run --rm tests python -m pytest -q tests/test_api.py tests/test_intake.py tests/test_schema.py
docker compose --env-file .local/compose.env run --rm tests python -m pytest -q tests/test_policy.py tests/test_worker.py tests/test_queue.py tests/test_dispatcher.py
git diff --check
```

## Executed verification

The Phase 1 baseline passed **46 tests in 2.49s** before implementation, and its existing receipt demo passed. The first expanded run had 114 passes and one test assertion failure (reading a backend PID after its connection closed); after correcting that assertion, 115 tests passed. Four added Retry-After/worker-failure/connection-loss cases brought the final run to **119 passed in 4.94s**. All runs used the disposable PostgreSQL test database. The one warning is the existing Starlette/AnyIO BlockingPortal deprecation.

The image built successfully, `git diff --check` passed, and the standalone second-dispatcher check exited 1 with `Another dispatcher holds the scheduler advisory lock`. The API, fixture and standalone dispatcher were restarted on the final image without replacing PostgreSQL or its volumes. The original Phase 1 receipt demo also passed after those deliveries had been sent.

The fresh-event HTTP demonstration accepted event `ed53c831-566a-4807-b5a6-afb50da08138`. Its backup delivery `7888f533-2327-495e-b1da-6ca28b62f722` and primary delivery `cc503613-b911-45d4-a94e-7358acf2135c` each visibly traversed ready → leased → succeeded, using one generation-1 claim. The fixture logged valid signatures and HTTP 204. Both closed attempts and succeeded rows remained present after application-service restart. Exact stored bytes and the repeated 202 receipt were unchanged.

These commands inspect the running services and exercise lock refusal (the last command is expected to exit 1 while the dispatcher is running):

```sh
docker compose --env-file .local/compose.env ps
docker compose --env-file .local/compose.env run --rm --no-deps dispatcher
```

No pre-existing Phase 1 defect was reproduced. No SQL migration, dependency update, local credential change, volume deletion or database reset was needed. External HTTPS/network-partition/power-loss tests were not run; TLS configuration errors use a focused transport test, actual backend termination is tested in the disposable DB, and uncertain COMMIT acknowledgement is simulated after a real commit. See DESIGN.md for the timeout, duplicate-effect and receiver-simulator limits.
