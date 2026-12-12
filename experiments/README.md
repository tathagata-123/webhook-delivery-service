# Reproducing the six evaluations

Campaign **`revalidation-ba0809e-GgBL4TqF`** measured clean revision `ba0809e5e12a6d1594095047c81ea758ebc06b42`, tree `4ee13c4b753033a064ef5ec301d1bd4a4d28b75f`. The [project overview](../README.md) summarizes the results. All five policy comparisons used this corrected source in both arms.

## Run from the repository root

Use host Python 3.9+ and a local Docker Compose v2+ engine. For the exact revision use a clean checkout at the measured SHA. No installed database or existing fixture is needed. Create a fresh, Docker-shareable output root. Keep the printed path. Never reuse an output folder. The quick command is optional and checks functionality only. The benchmark command reproduces the formal campaign.

```sh
ROOT=$(mktemp -d /tmp/webhook-evaluation-XXXXXXXX)
ROOT=$(cd "$ROOT" && pwd -P)
printf '%s\n' "$ROOT"
python3 experiments/run.py --experiment all --mode quick --trials 1 --seed 20261202 --output "$ROOT/quick"
python3 experiments/run.py --experiment all --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/benchmark"
```

To evaluate a group independently, use its own fresh path. These are full benchmark settings. The ingestion and crash scenarios execute once per invocation. Trial count controls comparative arms.

```sh
python3 experiments/run.py --experiment ingestion --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/ingestion"
python3 experiments/run.py --experiment crash --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/crash"
python3 experiments/run.py --experiment scheduling --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/scheduling"
python3 experiments/run.py --experiment overload --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/overload"
python3 experiments/run.py --experiment isolation --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/isolation"
python3 experiments/run.py --experiment circuits --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/circuits"
```

[The launcher](run.py) creates a random Compose project, a unique lab image tag, private PostgreSQL volume and tmpfs credentials. It publishes no ports. A new sender/receiver database pair with restricted runtime roles is provisioned per lab trial. The API, receiver and dispatcher are separate processes. The dispatcher uses its own advisory-lock session. The observer configures faults through SQL. The launcher tears down its project and tag. Keep logs and any partial files on failure. The lab timeout defaults to 1,800 seconds, with a maximum of 7,200. Each drain has its own 180-second limit and the child process stop wait is 12 seconds.

## Campaign record

The single **`benchmark/`** invocation completed in 286 seconds with all six groups, 39 focused test cases, 37 lab traces and 15 matched pairs. The five comparisons were FIFO versus fair, free versus bounded backlog, tenant cap, endpoint cap and circuit breaker. All pairs qualified. Ingestion, crash scenarios, the bucket check and calibrations are separate observations. No quick, partial or historical run contributed data.

The external evidence directory is `webhook-delivery-service-six.evidence/revalidation-ba0809e-GgBL4TqF/`, alongside the worktree. From there, verify all 84 original output files with `shasum -a 256 -c raw.sha256`. The manifest SHA-256 is `5de95ee8611b1d457332987e6214e7acd88dfa5d10b550e3c6b3f57a1ad6efa7`. See `commands.md`, `benchmark.log`, `benchmark/host.json` and `source.sha256` for provenance. The [historical audit](AUDIT.md) covers earlier campaigns and the excluded shutdown timeout.

Independent Python checks used only the standard library. They reconstructed payloads and offer schedules, checked actual release order, joined receipts to attempts and receiver records, and replayed pending futures and breaker transitions. Recalculation matched all 1,830 case fields, 259 aggregate differences and the rendered summary. See `reconcile.log`, `recompute.log`, `alignment.log`, `intake.log`, `scheduler.json` and the unrounded `formal.json`.

Docker Desktop on Apple M4 with 10 logical CPUs and 16 GiB host RAM. Lab limits were 4 CPUs and 2 GiB, PostgreSQL 2 CPUs and 1 GiB. See `limits.log` and `environment.log`. Python 3.12.12, [pinned dependencies](../requirements.txt), PostgreSQL 17.7, fsync, synchronous commit, full-page writes and checksums enabled. No warm-up. Readiness precedes release. Each of the 37 labs used a distinct pair of initially empty databases.

[Workload generation](workload.py) uses 256-byte typed JSON, one destination per event in the lab, seeded payloads and retry jitter. Quick preloads 48 slow then 16 healthy events. Benchmark preloads 240 then 80. Each pair uses the same seed in both arms, starting at 20261202 and adding the trial index. The three orders are baseline first, comparison first, baseline first. UUIDs, calibration rates, OS timing, preload duration and completion order can vary.

Lab defaults are FIFO, eight workers, both concurrency caps eight, circuits disabled, threshold four, cooldown one second, lease 15 seconds, 20 claims, start horizon 300 seconds, retry base/cap 0.1/1 second and poll 10 ms. Tenant rate, burst, tenant backlog and global backlog are 100,000 unless changed below. Focused pytest fixtures have their own small quotas. See `sender` → `dispatcher_ready.settings`, `quotas` and `faults` for each arm.

## Six questions and their evidence

Bare trial filenames below refer to `benchmark/`. Trial indices run from 0 to 2. Braces list the arm names to substitute, for example `scheduling-1-fair.raw.json.gz`.

### 1. Does one key admit a complete fan-out?

[Two requests](../tests/test_intake.py) wait on the same guard from distinct PostgreSQL backends. Compare identical bytes with a trailing-newline difference. Match each 202 receipt to the event digest, ordered delivery IDs and exact plus wildcard endpoints. Check the 409 conflict, excluded nonmatch, later subscription and single debit. Inject failure before inserting a second delivery and after updating the token balance. Neither case should leave any event, delivery or quota change. [Routing](../tests/test_subscriptions.py) also checks four event types, eight deliveries and exact stored bytes. See `ingestion.txt` and the eight snapshots in `ingestion.jsonl`.

### 2. What survives a dispatcher crash?

One worker, two-second lease. Block the first reply after the receiver commits. Join `before_kill`, `committed`, `attempts`, `arrivals`, `inbox` and `business` in `crash.raw.json.gz`. Verify SIGKILL exit, gate release, restart, expiry, reclaim and one mutation for a stable identity. `lost-reply.raw.json.gz` and `dead-with-effect.raw.json.gz` configure a six-second first post-commit delay against a five-second read timeout. Only the sender's elapsed call is observed. The exhausted-budget case permits one claim with a one-second lease. The stale result must leave the already dead state intact.

### 3. Does Beta wait behind Alpha?

`scheduling-{trial}-{fifo,fair}.raw.json.gz` uses Alpha and Beta header delays of 60 and 5 ms. Leave both caps at eight. Compare each tenant's time to first selection, p95 first-claim wait, p95 success latency and whole-window throughput. [Held futures](../tests/test_scheduling.py) also exercise wrap, skipping idle tenants and retries.

### 4. What does the service refuse under load?

`capacity-{trial}.raw.json.gz` measures 64 preloaded jobs with four workers and 60 ms delay. The pair replays one relative-time plan at 0.5×, 2× and 0.5× that rate for four seconds each in benchmark mode, two in quick. Round the offer count down in each stage. Tenants alternate except for 4:1 Alpha skew in the middle. Eight publishers allow 16 pending requests. Compare `overload-{trial}-{free,bounded}.raw.json.gz` with nonbinding limits versus 12 outstanding per tenant and 18 globally. Tokens stay nonbinding. Compare offered work and rejection reasons first. Admission changes which events can contribute to accepted-work latency.

Use `overload.jsonl` for the simultaneous last-slot races. In `bucket.raw.json.gz`, two tokens and one token/s isolate rate admission. Compare `last_refill` and `token_balance` through exhaustion, rejection, an unchanged duplicate receipt and refill. The duplicate 202 adds no logical event.

### 5. Can a slow destination occupy every slot?

With FIFO and the same 60/5 ms delays, reduce one cap from eight to two. `tenant-{trial}-{free,capped}.raw.json.gz` separates slow Alpha from healthy Beta. `endpoint-{trial}-{free,capped}.raw.json.gz` puts both endpoints under Alpha and measures `alpha.fast` separately. Compare healthy p95, total throughput and busy and idle slot-seconds. `isolation.txt` records [expiry cases](../tests/test_dispatcher.py) under both policies with and without spare endpoint capacity. Expiry cannot release an occupied future or allow its delivery ID to overlap.

### 6. What does an outage cost?

`circuits-{trial}-{off,on}.raw.json.gz` compares an uninterrupted 2.5-second pre-business Alpha outage with the breaker disabled and enabled. Both arms use 100/5 ms header delays. PostgreSQL sets `outage_start` at release. Use `outage_start ≤ decided_at < outage_end` for verified 503s, before the header delay. Check actual call durations separately. Observe the threshold, older settlements, complete drain and one probe per cooldown. The [dispatcher cases](../tests/test_dispatcher.py) in `circuits.txt` cover old results, failed submission, stale probes and uncertain commits.

## Reconciled results

Across all 37 lab traces, including calibration and fault cases, the generator sent all 11,606 offers. Publishers received 11,094 HTTP 202s including one duplicate, 469 HTTP 429s and 43 HTTP 503s. The receiver-side outage 503s below count a different request stream.

Of 11,093 logical deliveries, 11,092 succeeded and the deliberate one-claim case ended dead. None were censored or unclaimed. There were 11,647 claims, 11,647 outbound calls, 11,646 worker results and 11,647 verified arrivals. The worker killed in the crash case returned no result. The receiver committed 11,093 inbox keys and 11,093 effects. These totals describe the inventory. Performance comparisons use individual arms.

The duplicate race returned 202/202 for matching bytes and 202/409 for differing bytes. Each admitted one event, two destinations and one debit. Both injected failures left zero rows and unchanged balances. In the crash case, delivery `42f7d428-6b1b-4853-945c-d569dfc48c49` reached the post-commit gate under claim 1. The dispatcher exited with −9 before gate release. Claim 2 started 0.030787 s after lease expiry and succeeded 1.653779 s after the restart release. Two verified arrivals produced one inbox key and one effect. The sender timed out after 5.004 s in each delayed-reply case. Only the case with remaining budget retried.

Each row shows the median of three trial values per arm. The final column summarizes **within-pair** differences, which can differ from subtraction of the displayed medians. Times are seconds and rates are successes/s. Values are rounded once after aggregation. See `pairs.json` for individual arms and `formal.json` at the campaign root for additional rates, slot integrals and per-pair percentages.

| Comparison and metric | Baseline | Comparison | Median difference [min, max] |
|---|---:|---:|---:|
| FIFO → fair, Alpha first claim from release | 0.0133 | 0.0037 | −0.0098 [−0.0102, −0.0053] |
| Beta first claim from release | 2.074 | 0.002 | −2.072 [−2.113, −2.048] |
| Alpha p95 first-claim wait from release | 1.944 | 1.916 | +0.004 [−0.061, +0.007] |
| Beta p95 first-claim wait from release | 2.187 | 0.655 | −1.533 [−1.558, −1.482] |
| Alpha success p95 from acceptance | 2.466 | 2.438 | +0.012 [−0.076, +0.019] |
| Beta success p95 from acceptance | 2.562 | 1.032 | −1.530 [−1.578, −1.468] |
| Scheduling throughput | 145.55 | 152.78 | +6.26 [+2.92, +9.40] |
| Free → bounded, sampled peak | 181 | 18 | −163 [−168, −162] |
| Accepted offers | 624 | 453 | −171 [−171, −169] |
| Last offer start to final future removal or expiry | 1.348 | 0.086 | −1.261 [−1.370, −1.162] |
| Overload throughput | 46.57 | 37.61 | −9.20 [−9.64, −8.91] |
| Tenant cap 8 → 2, Beta success p95 | 2.563 | 0.702 | −1.860 [−1.906, −1.853] |
| Tenant cap busy slot-seconds | 16.52 | 17.81 | +1.30 [+1.29, +1.34] |
| Tenant cap idle slot-seconds | 1.19 | 54.75 | +53.64 [+53.50, +53.68] |
| Tenant cap throughput | 144.67 | 35.29 | −109.35 [−110.25, −108.89] |
| Endpoint cap 8 → 2, Alpha fast success p95 | 2.542 | 0.692 | −1.850 [−1.860, −1.846] |
| Endpoint cap busy slot-seconds | 16.47 | 17.87 | +1.38 [+1.27, +1.40] |
| Endpoint cap idle slot-seconds | 1.01 | 54.78 | +53.71 [+53.62, +54.05] |
| Endpoint cap throughput | 146.91 | 35.23 | −111.78 [−112.03, −108.84] |
| Breaker off → on, verified outage 503s | 176 | 10 | −166 [−166, −156] |
| Failed arrivals per logical Alpha delivery | 0.733 | 0.042 | −0.692 [−0.692, −0.650] |
| Beta success p95 | 4.041 | 0.601 | −3.450 [−3.460, −3.440] |
| Alpha success p95 | 6.671 | 7.530 | +0.859 [+0.727, +1.002] |
| Detection after cutoff | 0.193 | 1.005 | +0.808 [+0.799, +0.900] |
| Circuit throughput | 51.08 | 44.31 | −6.77 [−7.71, −5.69] |

**Scheduling and caps.** All 320 deliveries succeeded in each arm. Beta’s paired p95 reduction with fair selection had a median of 59.7% and a range of 58.7–60.7%. Alpha’s change varied in sign. Common-window Alpha and Beta rates went from 109.16 and 36.39 to 114.59 and 38.20 successes/s respectively. Both cap comparisons peaked at four of eight workers in the capped arms. Once healthy work finished, only two workers could serve the slow backlog. The endpoint cap raised the slow sibling’s median p95 from 2.45 to 9.07 s.

**Overload.** Calibrations yielded 51.45, 52.03 and 52.11 successes/s. The free arm had nonbinding limits and accepted every offer. The bounded arms refused a median 171 offers. All refusals occurred during the middle stage except one global 503 on the first offer of the final stage in trial 1. All accepted deliveries succeeded. Both arms peaked at four workers. Median busy time changed from 42.10 to 30.56 slot-seconds and idle time from 11.06 to 17.63. In all three free arms, the sampled backlog failed to return to two or fewer outstanding deliveries and stay there through the last offer. A paired recovery gain is undefined. The bucket check observed 1.061583 s of refill and no duplicate debit.

| Trial | Offered per arm | Bounded accepted | Tenant 429 | Global 503 | Sampled peak free → bounded | Bounded recovery |
|---|---:|---:|---:|---:|---:|---:|
| 0 | 615 | 446 | 157 | 12 | 180 → 18 | 0.467 s |
| 1 | 624 | 453 | 155 | 16 | 181 → 18 | 0.500 s |
| 2 | 624 | 453 | 156 | 15 | 186 → 18 | 0.576 s |

Sample starts were at least 50 ms apart. Arm medians ranged from 74.0 to 76.9 ms, with a maximum gap of 112.9 ms. Sampled peaks are lower bounds. From the last actual publisher start, median time to the final future removal or expiry was **1.348 → 0.086 s**. To the later `dispatcher_done` marker it was **1.374 → 0.128 s**. Neither measures child process exit.

**Circuits.** Each arm completed 240 Alpha and 80 Beta deliveries. Distinct Alpha IDs hit were 176 → 10, 176 → 10 and 168 → 12. Each hit ID had one outage failure. The median paired reduction in verified failures per logical Alpha delivery was 94.3% (92.9–94.3%). The dispatcher observed release 9.6–14.6 ms after the SQL timestamp. Median call times by arm were 104–107 ms for Alpha and 7 ms for Beta, including HTTP and receiver processing. Each enabled arm ignored 4–6 older settlements while OPEN. After cooldown and drain it issued one probe at a time, returning 503, 503 and 204. The last probe closed the circuit in 115–121 ms. The breaker reduced failed traffic and Beta latency while delaying recovery detection and lowering throughput.

## Scheduler verification

All 37 final dispatcher stops completed within the existing 12-second wait. Each trace ended with `dispatcher_done` at zero pending and a separate `stopped` timestamp after the child exited. The intentional SIGKILL preceded a successful restart. All 11,647 calls followed future registration, including all nine probes after the transition to HALF_OPEN. Scheduler replay also confirmed 5,952 oldest eligible selections in the preloaded scheduling, cap and calibration cases.

A separate live project replayed both Phase 10 faults on a verified export of the measured commit. The test sent SIGTERM before and during a staged wait lock, then tested the scheduler’s native sleep. Each child exited with code 0 and a new session acquired the advisory lock. The submission test forced a real executor’s second thread to fail at startup after enqueue. The accepted worker returned 204. The rejected probe had zero verified arrivals, inbox rows or effects. Its circuit stayed OPEN and its first claim remained leased for recovery. See `regression/livecheck.log`.

The isolated suite passed 131 tests. Additional injections covered signals during drain and before lab release, failed registrations and successful probe ordering. See `regression/smoke.log`, `regression/scheduler/` and `regression/run-extra.log`. These cases exercise specific interleavings. Shutdown can still wait for the poll interval and in-flight HTTP. Three local trial pairs per policy cannot establish production throughput or isolate a speed change caused by the fixes.

## Reading raw data

Each completed lab case has a compressed `.raw.json.gz` observation written before validation and a derived `.json` summary. Focused tests emit `.txt` and selected snapshots emit `.jsonl`. [The reporter](report.py) writes `pairs.json` and `SUMMARY.md` after the groups complete.

| Fields | Interpretation |
|---|---|
| `offers`, `events`, `deliveries` | A plan entry has tenant, key, number, kind and, for live traffic, stage and relative `due_s`. A sent request adds digest, `sent`, `ended`, HTTP status, reason and receipt. A driver miss has `missed_at`. Join the receipt's event ID to stored bytes/digest and acceptance time, then endpoint and delivery IDs. |
| `attempts`, `sender` | One row per committed claim, keyed by delivery ID and claim number. Compare `claim`, future add/remove, `outbound_call`, `outbound_result`, `settlement`, `stale_settlement` and `expiry`. Calls may be fewer than claims. A killed worker may have no result. |
| `receiver`, `arrivals`, `inbox`, `business` | Join by endpoint and delivery ID. Verified decisions count requests including duplicates and outage failures. No claim number crosses the wire. Successful inbox insertion contributes one committed effect, reconciled by endpoint from an empty database. |
| `n`, `success`, `dead`, `censored`, `unclaimed` | Logical deliveries by cohort. Ready and leased at cutoff are censored. Unclaimed counts can overlap other states. P95 uses sorted rank `ceil(0.95 × n)` within one arm and cohort, with only successful deliveries for completion latencies. |
| `wait_p95`, `release_wait_p95`, `latency_p95`, `completion_p95` | Time to first claim from acceptance or release respectively, then time to successful terminal write from acceptance or release. Acceptance includes preload waiting. Release measures scheduling after readiness. |
| `measurement_s`, `throughput` | Divide successful deliveries by the common window from SQL release to the last terminal write across all cohorts. This includes work finished after the last offer. Incomplete windows have no throughput. |
| `slot_window_s`, `*.slot_s`, `idle_slot_s` | Integrate pending futures from monotonic `start_mono` to last removal or expiry. Truncate killed work at `exit_mono`. Sum endpoint busy time once. Idle time equals workers times window minus busy time. Queue leases can differ from occupied slots. |
| `samples`, `peak_backlog`, `recovery_s`, `drain_s` | Samples count ready plus leased, globally and per tenant. Sample starts are at least 50 ms apart. Peaks are lower bounds. Recovery starts at overload end and ends at the first sample from which backlog stays at or below the arm’s pre-overload peak through the last offer. Missing means unobserved. `drain_s` is the nonnegative interval from the last actual publisher start to the last future removal or expiry, whichever is later. It excludes the later completion marker and process teardown. |
| `outage_503`, `distinct_hit`, `amplification` | Verified Alpha failures in the SQL interval, unique delivery IDs among them, and failures divided by **all** logical Alpha deliveries, including those suppressed throughout the outage. |
| `release_lag_s`, `detection_s`, `probe_closure_s` | Database time from release to dispatcher trigger, then separately from outage cutoff to first successful post-cutoff Alpha settlement with committed history. Attempt `finished_at` is a pre-commit proxy. Probe duration uses monotonic HALF_OPEN to CLOSED transitions. |

Require identical ordered offers, digests, relative due times, sent flags, seeds, delays, quotas and effective settings outside the intended change. Compare the same baseline and comparison roles even when execution reverses. Compute comparison minus baseline per pair, then median and observed range of paired differences. A relative reduction is `100 × (baseline − comparison) / baseline` only for a positive baseline. Require three complete matched pairs with alternating order for a comparative claim. An absent value is never zero. Do not pool trials or infer an effect from differing workloads, missing evidence or a failed correctness check.

The archived [quick](results/quick/host.json) and [benchmark](results/benchmark/host.json) records both identify dirty revision `1303268`. They used different cohorts, fault schedules and recovery timing. [Historical audit notes](AUDIT.md) identify the old artifacts. Neither campaign contributes measurements here.
