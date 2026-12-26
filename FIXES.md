# Webhook V5 release notes

This revision keeps one elected scheduler, bounded HTTP workers, PostgreSQL as the source of truth and the receiver inbox. FIFO remains the default. For installation or a database already in use, follow the [README](README.md#run-locally). Keep existing credentials and volumes. The optional index upgrade adds no columns and changes no stored events or delivery states.

## What changed

| Failure or cost | Change | Regression coverage |
|---|---|---|
| A blocked writer occupied all available API connections | Apply per-tenant limits to concurrent writes, before body reads and before pool checkout. Timeout returns 503 `tenant_saturated`. | [Write isolation](tests/test_write_isolation.py) |
| Admission consumed the whole start window while waiting on the global row | Sample the database clock in the final reservation. On expiry return 503 `admission_expired` and roll back the key, fan-out, tokens and counters. | [Write isolation](tests/test_write_isolation.py) |
| One blocked terminal result caused another tenant's completed HTTP 204 to expire | Give the scheduler a 50 ms lock timeout. Retain the result and jitter decision on confirmed counter rollback. Prioritize new completions before retrying SQL. | [Recovery edges](tests/test_recovery_edges.py) |
| The sweeper kept choosing a locked row | Rotate past deferred work. Limit rows and check elapsed time between transactions. Preserve terminal decisions within the current scheduler session. | [Queue](tests/test_queue.py) and [recovery edges](tests/test_recovery_edges.py) |
| Missing signing keys consumed claims | Validate signing IDs and database tenants before election. A waiting standby rechecks the database at promotion. New receiver fixtures validate public IDs. | [Startup and election](tests/test_preflight.py) |
| A fatal SQL failure retained the election lock while a worker drained | Close the owner session immediately on fatal failure, then discard worker results without SQL. Graceful shutdown can still settle work. | [Recovery edges](tests/test_recovery_edges.py) |
| API readiness concealed the absence of a scheduler | Add `GET /dispatcherz`, a read-only check for a granted scheduler lock in this database. `GET /readyz` continues to check API database readiness. | [Startup and election](tests/test_preflight.py) |
| Clock rollback could abort settlement or understate the retry delay | Floor recorded completion at the claim timestamp, keep the real lease boundary and account for a future refill timestamp. | [Recovery edges](tests/test_recovery_edges.py) and [intake](tests/test_intake.py) |
| Blocked or broken stdout could affect publication | Queue bounded, best-effort JSON logs. Record missed messages with `dropped_before`. Emit successful and duplicate receipts after leaving the transaction. | [Telemetry](tests/test_metrics.py) |
| Delayed rows made empty scans expensive | Use a stable statement time to search and recheck eligibility on the write. Add partial indexes for the deadline and exhausted-claim branches of the sweep. | [Claim boundaries](tests/test_queue.py) and [index installation](tests/test_schema.py) |
| Extracted ZIPs could not launch the lab, and stale summaries could pass replay | Fingerprint the source tree without Git. Verify the requested trial matrix, rederive metrics from raw observations, check saved reports and record a file manifest. | [Replay tests](tests/test_experiment_replay.py) |

## Verification

The full suite passed **259 tests** on Python 3.12.16 and PostgreSQL 17.7 with three dependency deprecation warnings. The test server used checksums and durable commits. The verification run used native PostgreSQL and local Uvicorn processes on loopback. It did not exercise the Compose build, container resource limits or historical cross-version throughput comparisons. The Dockerfile pins Python 3.12.12.

The [quick run](experiments/results/verification/SUMMARY.md) covers all ten experiment groups and includes 44 compressed raw traces. It includes a real process kill, loss of a database session, retry after receiver commit, the one-claim dead-with-effect case, admission under contention, overload, isolation, circuits, borrowing, scheduling and sparse and dense tenant rosters. Its [source fingerprint](experiments/results/verification/host.json) and [raw manifest](experiments/results/verification/raw.sha256) identify the inputs. From the repository root with the pinned Python dependencies installed, replay without starting a server.

```sh
python3 -m experiments.replay experiments/results/verification
```

Additional independent checks used disposable databases. They were separate from the included quick run.

- A stress test with concurrent duplicate publishers, two destinations per event and synthetic 503 then 204 responses produced 40 unique events, 80 successful deliveries and 160 closed attempts. All 513 counter snapshots matched. Outstanding deliveries peaked at the configured limit of 12.
- A randomized reference scheduler agreed with PostgreSQL on 2,000 fair-selection cases, including 644 empty selections.
- With 100,000 future-ready deliveries for one tenant and nothing due, the final candidate and sweep plans each filtered zero delivery rows. The earlier sweep without the two new indexes filtered 100,000 rows. This synthetic check bypassed normal admission. The planner may still prefer a scan on small tables, and extra indexes cost space and writes.

Use the [experiment guide](experiments/README.md) to repeat the checks or launch matched runs with both source snapshots. A simulated launcher checked the comparison script's staging and alternating order. The original V3 and V4 snapshots were unavailable for this run. The [historical benchmark](experiments/results/benchmark/SUMMARY.md) and [earlier quick run](experiments/results/quick/SUMMARY.md) remain separate.

## Remaining limits

A single hot writer tenant has less opportunity to monopolize the API, but several tenants can still exhaust shared resources. The global quota row remains a serialization point. The 50 ms timeout applies per lock, so total scheduler latency can exceed it. A hung lock owner can appear elected. Monitor attempt progress and process health as well. Wall-clock shifts still change effective lease durations. Logs can be lost under overload or process death. A delayed or lost reply can lead to repeated HTTP calls or a dead delivery with a committed receiver effect. Retain the receiver inbox while retries and replays remain possible.
