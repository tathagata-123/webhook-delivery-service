# Experiment methodology

Run from the repository root with Docker Compose v2 and host Python 3. The host launcher uses only the standard library; the pinned application image supplies experiment dependencies.

```sh
python3 experiments/run.py --mode quick --output experiments/results/reproduce-quick
python3 experiments/run.py --mode benchmark --output experiments/results/reproduce-benchmark
python3 experiments/run.py --experiment crash --output experiments/results/reproduce-crash
python3 experiments/run.py --experiment duplicate --output experiments/results/reproduce-duplicate
python3 experiments/run.py --experiment scheduling --mode benchmark --output experiments/results/reproduce-scheduling
python3 experiments/run.py --experiment overload --output experiments/results/reproduce-overload
python3 experiments/run.py --experiment circuits --mode benchmark --output experiments/results/reproduce-circuits
python3 experiments/run.py --experiment verification --output experiments/results/reproduce-verification
```

Each output directory must be new. `--seed` defaults to 20261202; `--trials` to 3. Quick comparative cohorts contain 180 noisy/60 healthy deliveries; benchmark cohorts contain 2,000/1,000. Override with `--noisy` and `--healthy`. `--stage-seconds` defaults to 4, `--outage-seconds` to 5, trial drain timeout to 180 seconds, overall timeout to 1,800 seconds. CLI bounds prevent accidental unbounded runs.

The random Compose project has an exclusive named PostgreSQL volume, no host ports, a 2 CPU/1 GiB database limit and 4 CPU/2 GiB lab limit. Each arm creates new UUID-named sender and receiver databases, provisions the existing restricted runtime roles, starts real API/receiver/dispatcher processes and drops only its own databases after shutdown. Private fixture files live on container tmpfs. The lab creates local endpoints via the API and uses the returned IDs to configure faults through isolated receiver SQL. The launcher removes only its random project/volume in `finally`. Existing developer databases, volumes and `.local` files are never reset. If a host is forcibly powered off, inspect Docker projects named `webhook-exp-*` before manually removing an abandoned experiment project.

`run.py` owns environment/process lifetimes and scenarios. `workload.py` generates fixed-size seeded payloads, bounded API offers and a seeded instance of the existing `Dispatcher`. `report.py` captures database observations and generates Markdown from raw observations. No scheduling, retry or admission policy is reimplemented in experiments.

## Scenarios

| Scenario | Configuration and verification |
|---|---|
| Crash | One worker, 2-second lease, circuits disabled. Gate the receiver after commit, read the open attempt, kill the dispatcher and wait for exit. Release the gate and restart. Verify the same ID with a higher claim number, success, two arrivals and one effect. JSON includes crash, restart, lease, reclaim and success timestamps. |
| Lost response | One worker, 15-second lease, circuits disabled. Receiver commits then delays its first response headers six seconds, exceeding the real five-second HTTP read timeout. Retry sends the same ID; timeout then success, two verified arrivals, one inbox key and effect. |
| Scheduling | Three paired trials plus healthy-only baselines. Alpha preloaded before Beta; same payload sequence/seed, fan-out one, eight workers and nonbinding tenant/endpoint caps of eight. Alpha headers take 60 ms, Beta 5 ms; circuits off. Alternate FIFO/fair arm order. |
| Overload | Estimate capacity from a saturated healthy queue at four workers/60 ms receiver delay. Independent traffic stages offer 0.5×/2×/0.5× that estimate, then drain. Fan-out one, token rate/burst 100,000; tenant backlog 20, global 30. Eight API clients, at most 16 pending submissions. Separate 1-token/s, burst-two scenario proves rate rejection and refill. |
| Circuits | Three paired enabled/disabled arms, alternating order. Healthy warmup, then identical noisy-first preloaded cohorts. After preload and dispatcher readiness, the receiver database sets a continuous 503 interval beginning at release. Alpha delays headers by 150 ms even during the outage. Beta delays them by 5 ms. Eight workers/caps, FIFO, threshold 3, cooldown 2 seconds, max 100 claims, 300-second delivery lifetime. Trace checks forbid cooldown claims and additional HALF_OPEN claims. |

Except the crash lease/worker override and the explicitly documented overload settings, the lab uses a 15-second lease, retry full jitter with base 0.1 second and cap 1 second, 10 ms poll, 100 claims per delivery, and a 300-second start horizon. Each publication, including the rate probe, has a 256-byte typed body and one destination. The report reads both values from the accepted rows. Actual complete configuration, quotas, Python/PostgreSQL versions and durability settings appear in every trial JSON. `host.json` records host hardware, source commit and dirty status. Normal application defaults remain unchanged.

Benchmark p99 has 1,000 healthy completions **per arm and trial**; quick p99 has only 60 and is weak. Three trials are a small local sample even at benchmark size. Receiver delays, persistence, host contention, SQL/HTTP overhead and sequential preloading all affect measured latency. There is no universal throughput guarantee.

## Definitions and evidence

- **End-to-end latency:** event acceptance to recorded successful delivery, only for successes. Dead and unresolved counts are shown alongside it.
- **First-claim wait:** event acceptance to the first committed claim. **Release wait:** first claim minus common dispatcher release, avoiding different preload durations when comparing scheduling opportunities.
- **Throughput:** successful cohort deliveries divided by last cohort terminal timestamp minus dispatcher release. It includes drain; stage throughput counts successes within the stage interval.
- **Observed request amplification:** verified receiver arrivals divided by distinct accepted cohort deliveries. **Claim amplification:** committed claims divided by that cohort count.
- **Percentiles:** nearest rank, `sorted(values)[ceil(p*n)-1]`. Summaries retain individual trials and paired median/range; there is no averaging of p99 into a stronger statistical guarantee.
- **Backlog and oldest due age:** sampled about every 100 ms. Due age considers ready, due, unexpired rows within claim budget, including rows temporarily excluded by physical caps or circuits. It is not remote receiver latency.
- **Worker occupancy** counts local futures until the scheduler processes them, including calls whose leases expired. Samples also include SQL leased counts. New scheduling and circuit trial JSON files retain cohort `pending_events` with monotonic add/remove times, endpoint, tenant, delivery and claim number. Compare these times to circuit transitions within the same dispatcher process.

Circuit JSON records the database release time (`outage_at`), the dispatcher timestamp just before it starts scheduling (`trigger_at`), their difference (`trigger_lag_s`) and the exclusive service restoration cutoff (`recovered_at`). Each verified cohort arrival records `decided_at` and `simulated_status`. A 503 decided during the outage still counts if its headers arrive after restoration. Recovery latency runs from the cutoff to the first observed successful Alpha response.

The sender records outbound calls immediately before `send_once` and matches results by `(delivery_id, claim_number)`. The report reconciles those calls with closed attempts after drain. A claim alone cannot establish that HTTP started. Verified receiver arrivals are independent evidence. Receiver inbox and business records prove committed local effects. The crash and lost-response JSON retain both timelines. Comparative cohorts retain delivery-level CSV with `claim_count` and aggregate observations. No arbitrary response bodies, secrets or payload dumps are retained.

Transaction tests exercise final-slot intake races, rollback during fan-out and debit, capped scheduling and expired future accounting. The experiment reconciles accepted events and destinations against final database rows. Tests separately cover no-match atomic rejection, frozen receipts, tenant isolation and final delivery states. `--experiment verification` runs the full suite and records a separate run of `test_ingestion_routing` in `subscriptions.txt`. The `circuits` arm exercises real HTTP failures and single-probe recovery.

## Interpretation

Fair scheduling grants new opportunities; it cannot preempt active HTTP work. Inspect Alpha as well as Beta, baseline as well as mixed load, acceptance-relative latency as well as release wait, and whole-cohort throughput. Report small or adverse differences.

A circuit may reduce failed requests while delaying detection of a recovered endpoint and increasing its delivery delay. Existing in-flight calls finish; their completions do not close an already OPEN circuit. A successful probe restores normal work. State resets after restart. Focused tests cover deadlines and new publications while a circuit is open.

The cooperating receiver's transactional inbox prevents duplicate local business effects within retained delivery-identity scope. This is **not** universal end-to-end exactly-once delivery. Separate PostgreSQL fencing tests, not the SIGKILL alone, demonstrate rejection of stale ownership.

## Archived campaigns and verification

The archived circuit trials predate continuous database-clock outages. Their original measurements use a replenished sequence of errors. Compare enabled and disabled trials within the same campaign.

- [Benchmark](results/benchmark/SUMMARY.md): all five experiments, three paired comparative trials, 1,000 healthy completions per arm/trial; 40,483 cohort deliveries reconciled.
- [Quick mode](results/quick/SUMMARY.md): the small, reproducible demonstration workloads, with weak p99 estimates explicitly labeled.
- [Startup verification](results/startup-verification.json): original Compose setup, fresh bootstrap/refusal, repeated role initialization, HTTP examples, metrics, enabled circuits, and the original tests in a temporary repository copy.

Raw CSVs are gzip-compressed without dropping rows. For example:

```sh
gzip -dc experiments/results/benchmark/scheduling-0-fifo.csv.gz | head -5
```

The original benchmark's drain measurement includes dispatcher shutdown and is an upper bound on the final queue-draining period. The final quick runner also records the exact last-terminal minus drain-start duration. Quick results additionally retain per-tenant peak outbound worker observations; benchmark worker peaks refer to the dispatcher future map, with per-tenant leased samples available in JSON. Original benchmark CSV observations are unchanged by subsequent report formatting/compression.
