# Webhook delivery service — Phase 1

A multi-tenant FastAPI receipt API backed by a durable PostgreSQL queue. This phase accepts events and freezes their destination set. It **does not send HTTP requests**, start a dispatcher, run a receiver, or implement replay.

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
```

Bootstrap only works on an empty database; repeating it exits with a clear message and leaves the database unchanged. On later starts, omit bootstrap. Compose owns named project volumes and never resets them. To stop while preserving data:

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

Every `/v1` route requires tenant bearer credentials. Tenant identity comes only from credentials. Foreign and unknown UUIDs return the same 404. Delivery history uses `limit=20` (1–100), `after_generation=0` and `after_run=0`; follow `next_generation` and `next_from_run` separately. Histories are empty in Phase 1.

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

Each tenant has three trusted bindings: `primary`, `backup`, `audit`, with deterministic endpoint UUIDs and full URLs under `http://receiver:9000/<tenant>/<alias>`. Registration accepts **only** an alias. Bindings are immutable after activation, including across configuration changes. The receiver hostname is a placeholder for a later phase; no receiver is started now. Nonlocal configuration requires HTTPS. Demo configuration requires explicit `LOCAL_DEMO=1`; the API host port binds to loopback. Do not deploy this fixture. Supply private credentials/config and TLS for a real deployment. No redirect-following or delivery code exists in this phase.

Study `DESIGN.md`, then `sql/sender.sql`, `settings.py`, `db.py`, `intake.py`, `queue_store.py`, `api.py`, setup/demo scripts and tests. SQL and runtime transaction boundaries are explicit. No ORM, job broker, worker framework or frontend is used.
