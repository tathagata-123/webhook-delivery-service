# Final correctness audit

Audit scope: all `app/`, `receiver/`, SQL initialization/migration files, fixture/demo scripts and tests. Preserve the single-dispatcher architecture and existing HTTP/SQL contracts. No speculative rewrite or new product capability was required.

| Guarantee | Implementation | Executed evidence |
|---|---|---|
| Authentication, foreign IDs, bounded raw JSON | `api.authenticate`, `read_object`, `AdmissionLimit` | `test_api`, `test_intake` tenant namespaces, chunked/oversize bodies, finite admission and pool rejection |
| Idempotent, atomic event/fan-out acceptance | `intake.publish`, guard; unique keys and composite FKs | Parallel duplicate bodies, final-slot contention, injected fan-out/debit rollback, frozen receipts |
| Token correctness and hard backlog limits | `intake.admission` using post-lock DB time | Fractional refill, backward clock, burst, leased/delayed backlog, guard waiter, intake/replay final-slot races; live overload/rate probe |
| Subscription matching and migration | `register_endpoint`, `publish`, subscription SQL | Exact/wildcard routing, no duplicate destinations, tenant isolation, no-match rollback, matched fan-out quotas, registration race, legacy receipt preservation and failed/repeated migration rollback |
| Single scheduler and bounded physical work | `open_scheduler`, `Dispatcher.step/run` | Advisory lock exclusivity, all caps, blocked-old-endpoint filtering, active ID exclusion, expired-but-running futures, graceful shutdown and DB failure |
| Durable claims and fenced results | `claim_one`, `settle`, `finish_locked`, `sweep` | Two-session claim race; real PG generation 1→expiry→generation 2→rejected old settlement; expired/lock-wait finalizers; atomic attempt rollback; SIGKILL experiment |
| Unsent or uncertain claims | Commit before submission; no send after uncertain commit | Pre-send final-claim exhaustion, submit failure, uncertain COMMIT acknowledgement, startup inherited lease drain |
| Retry/deadline/replay semantics | `policy`, `intake.replay` | Status classification, jitter bounds, HTTP dates/huge Retry-After, start deadlines, exhaustion, operator authorization, duplicate replay and stale old-run results |
| Circuit isolation and single probe | `CircuitBreaker`, dispatcher filters | Both policies, open/cooldown, drain-before-probe, all probe outcomes, stale settlement, fatal commit, replay while open, restart reset; matched real HTTP experiment |
| Receiver signature and local effects | `verify`, `receive`, separate DB roles | Tampered bytes/identity/timestamps/duplicate headers rejected before arrival; concurrent duplicates; rollback then retry; lost response; role isolation |
| SQL and connection discipline | Explicit short transactions, bounded pools, static queries/quoted DDL | Schema constraints/indexes, durability assertions, idle scheduler while HTTP runs, no receiver idle transaction during delayed errors, repeated restricted-role provisioning |

## Reproduced defects fixed

1. **Slow error headers were ignored.** The receiver returned scripted 429/503/etc. before applying `slow_headers`, so the existing combination could not simulate an outage consuming HTTP worker time. It now applies the configured header delay outside a transaction before returning the scripted error. The new real-HTTP regression verifies a read timeout, independently committed arrival evidence, no inbox/business effect and no held transaction, followed by successful recovery.
2. **Concurrent metric records could interleave.** `print(record, flush=True)` writes the record and newline separately. The first quick experiment showed fewer parseable outbound observations than durable claims/receiver counts. `metrics.emit` now serializes a complete record with a small process-local lock. A deliberately yielding stream regression checks every concurrently emitted line is complete JSON. Final experiments assert outbound/receiver observation counts reconcile, so missing telemetry cannot silently enter published results.

Experiment development also corrected Compose one-off service aliases and restarted-dispatcher release synchronization. Development runs are retained only under ignored `.local/phase4-development`; published evidence is from corrected runs. No application assertion was weakened or test skipped.

## Verification record

The original suite passed **250 tests** before changes. Two focused regressions bring the final suite to **252 tests**. See the retained `tests.txt` for actual final counts and duration; the existing Starlette/AnyIO deprecation warning does not affect the assertions. Tests create disposable databases and restricted test roles and never reset installed data.

The fresh schema and migration checks run against real PostgreSQL with fsync, synchronous_commit, full_page_writes and data checksums enabled. The migration test preserves byte-for-byte snapshots of old endpoints/events/deliveries/attempts/replays/tenant rows, verifies rollback on injected failure and confirms a repeated migration fails without mutation.

Final campaign and documented startup verification details are recorded with the measured results and final repository report. Claims in README must agree with those observations. No distributed or production-scale behavior is claimed.

The final original-Compose verification passed 252 tests (zero failures/skips) and exercised every documented initialization/start/metrics/migration flow in a fresh temporary copy. The standalone subscription and circuit demonstrations passed in both campaigns. The strengthened fencing test compares the entire generation-2 delivery and attempt before/after stale settlement. No unresolved reproducible application correctness defect was found within the stated scope.

Repository review scanned all five existing commits (80 unique blobs) for private-key, AWS-key, GitHub-token and service-token patterns and suspicious environment/cache/database paths; no matches or tracked private fixture files were found. This scoped scan is not a guarantee against every possible secret format. Local/public test constants are intentional. No Git history was rewritten, and no commit or push was made.

## Code size

The final count is 1,253 application Python lines (`app/` + `receiver/`), 739 experiment lines, 672 fixture/demo/provisioning lines, 2,002 test lines and 157 SQL lines: **4,823 total handwritten executable Python/SQL lines**. Count physical nonblank, non-comment-only lines, excluding standalone Python module/class/function docstrings. Include SQL DDL and PL/pgSQL; exclude generated data, dependencies, caches, documentation, YAML and Dockerfile. See [machine-readable counts](results/code-size.json).
