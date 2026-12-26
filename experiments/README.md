# Webhook delivery experiments

Start with the [V5 verification summary](results/verification/SUMMARY.md). You can check the recorded results without running a service, or start a new workload in an isolated Docker Compose project. All commands below run from the repository root.

| Goal | Where to start | What you need |
|---|---|---|
| Check the 44 published traces | [Replay the included run](#replay-the-included-run) | Python 3.12 and the pinned dependencies |
| Inject faults or compare policies in this version | [Reproduce a run](#reproduce-a-run) | Docker Compose and Python on the host |
| Compare the same workload across implementations | [Compare two snapshots](#launch-a-comparison-across-two-snapshots) | Two compatible source directories |
| Interpret the three-trial Docker figures | [Historical benchmark conditions](#benchmark-conditions) and [results](#benchmark-results) | The report below. Its original trace archive is separate. |
| Read the two older CSV archives | [Archived CSV runs](#archived-csv-runs) | Their own summaries and host records |

V1 through V5 describe stages of the implementation. This repository contains the V5 source. The commands for V5 work without any earlier Git commits or tags.

## Replay the included run

The verification run used Python 3.12.16, native PostgreSQL 17.7 and local Uvicorn processes on Linux. It ran all ten groups in quick mode with seed `20261202` and one trial. The run had no Compose resource limits. Use the results to inspect failure handling and scheduling decisions. A single trial gives little information about run-to-run variation.

Create an isolated Python environment and install the [pinned packages](../requirements.txt). Once installed, replay works offline.

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m experiments.replay experiments/results/verification
```

A successful replay prints `Trial matrix, observations and saved results agree.` The verifier reads the saved files, checks each expected trial and its test transcripts, recomputes the metrics and compares the reports. It never starts PostgreSQL or rewrites the results.

### Trace one delivery across a crash

In the [crash case](results/verification/crash.json), the receiver commits the order and waits before replying. The dispatcher dies during that wait. Its replacement can reclaim the delivery only after the first lease expires. Run this short check to see which records count requests and which count effects.

```sh
.venv/bin/python - <<'PY'
import json
from pathlib import Path

root = Path("experiments/results/verification")
fields = ("claims", "verified", "inbox", "effects", "success", "dead")
print("case", *fields)
for name in ("crash", "lost-reply", "dead-with-effect"):
    trial = json.loads((root / (name + ".json")).read_text())
    print(name, *(trial[key] for key in fields))
PY
```

| Case | Claims | Verified requests | Inbox keys | Effects | Sender outcome |
|---|---:|---:|---:|---:|---|
| [Crash](results/verification/crash.json) | 2 | 2 | 1 | 1 | Succeeded after restart |
| [Lost reply](results/verification/lost-reply.json) | 2 | 2 | 1 | 1 | Succeeded on retry |
| [One claim allowed](results/verification/dead-with-effect.json) | 1 | 1 | 1 | 1 | Dead after expiry |

The last row explains why a terminal failure cannot tell an operator whether an order took effect. Check the receiver before initiating any independent replacement action. The [raw crash trace](results/verification/crash.raw.json.gz) records both attempts, the receiver arrivals and the inbox entry.

### Inspect the other groups

| Question | Evidence from the same run |
|---|---|
| Can a second tenant publish while the first waits on a lock? | [Beta committed while Alpha was blocked](results/verification/admission-0-probe.json). |
| How long does recovery take after a process dies? | In the [standby trial](results/verification/failover-0-sigkill.json), promotion took 9.2 ms. The original delivery succeeded 1.97 s after the fault because its lease remained live. |
| Does a lost database session stop an HTTP call? | [The calls overlapped](results/verification/failover-0-session_loss.json). Two arrivals produced one effect. |
| What happens with idle tenants? | The scheduler completed [64 deliveries with two active tenants](results/verification/active-0-sparse.json) and [256 with all 128 active](results/verification/active-0-dense.json). Both fixtures registered 128 tenants. |
| How much work can a single endpoint use? | The [fixed cap](results/verification/borrowing-solo-0-static2.json) peaked at two registered futures. [Borrowing](results/verification/borrowing-solo-0-dynamic.json) reached eight. Each trial delivered 48 events. |
| What did the backlog limit cost? | The [run with high limits](results/verification/overload-0-free.json) accepted 276 offers. The [bounded run](results/verification/overload-0-bounded.json) accepted 194, returned 77 tenant rejections and five global rejections. Sampled peaks were 97 and 18. |

The [paired results](results/verification/pairs.json) cover policy changes within V5. For example, [FIFO](results/verification/scheduling-0-fifo.json) and [fair scheduling](results/verification/scheduling-0-fair.json) both completed 64 deliveries. For Beta’s 16 deliveries, p95 time from acceptance to success was 1.458 s and 0.934 s respectively. With just 16 samples, the nearest-rank p95 is the slowest observation.

### Evidence and source identity

The [run metadata](results/verification/host.json) lists the inputs used when the traces were captured. Of 55 recorded files, only `.dockerignore` changed during release packaging. The application, SQL, tests and experiment code still match. That one packaging change explains why the aggregate source digest differs. Markdown documentation is outside the fingerprint.

Six test logs replace local paths with `<project>` and `<venv>`. Three test names in the ingestion log had trailing spaces removed. The [manifest](results/verification/raw.sha256) covers the published logs and raw inputs. The 44 compressed traces, test snapshots and measurements are unchanged. A successful replay establishes internal consistency of these files. It cannot establish the original host environment independently.

The [release notes](../FIXES.md) describe the separate full test suite. Counts in the focused experiment logs cover only the tests selected for that workload.

## Reproduce a run

Use Python 3.9+ on the host and Docker Compose v2 with `--wait` support. Each run needs a new absolute output directory accessible to Docker. The launcher creates the directory. Keep the saved `results/verification` directory unchanged.

For a functional check, run the quick workload. The commands print a temporary directory and write the report under `quick/`.

```sh
ROOT=$(mktemp -d /tmp/webhook-evaluation-XXXXXXXX)
ROOT=$(cd "$ROOT" && pwd -P)
printf '%s\n' "$ROOT"
python3 experiments/run.py --experiment all --mode quick --trials 1 --seed 20261202 --output "$ROOT/quick"
```

For a longer benchmark of this checkout, keep the same shell and use a separate output path. The paired policy groups run three trials by default.

```sh
python3 experiments/run.py --experiment all --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/benchmark"
```

For one group, replace `all` with `ingestion`, `crash`, `failover`, `scheduling`, `overload`, `isolation`, `borrowing`, `circuits`, `admission` or `active_tenants` and change the output path. Ingestion and crash run once per invocation. A new benchmark uses the code in this directory. The [historical report](#benchmark-results) predates four of the ten groups.

[The launcher](run.py) provisions a private Compose project with a dedicated image tag, PostgreSQL volume and temporary credentials. It publishes no ports. Each lab case starts separate API and receiver processes against fresh sender and receiver databases. Cases that dispatch start the scheduler separately with its own advisory lock. The lab configures receiver faults through SQL. Project teardown leaves the output files on the host.

The lab timeout defaults to 1,800 seconds and permits up to 7,200. Each drain has a 180-second limit. Each child has 12 seconds to exit. A failed run can leave partial traces and diagnostics.

### Verify saved results offline

Use the virtual environment from [the replay instructions](#replay-the-included-run). Run the command for each workload you completed.

```sh
.venv/bin/python -m experiments.replay "$ROOT/quick"
.venv/bin/python -m experiments.replay "$ROOT/benchmark"
```

New runs store the requested groups, mode, trial count, seed, side and optional trial index in `host.json`. The file records SHA-256 digests of the Python, SQL, dependency, test and container inputs, plus a digest of that file list. Git commit and dirty state are null when unavailable. Keep the source directory unchanged during a run. To display the current fingerprint for comparison with a new run, use `python3 -c "from experiments.run import source_identity; print(source_identity()['source_sha256'])"`.

For compatible lab output without `host.json`, specify the actual plan, for example `.venv/bin/python -m experiments.replay "$ROOT/benchmark" --experiment active_tenants --mode benchmark --trials 3`. For a single indexed admission or active tenant comparison, also pass `--trial-index 1` for index 1 and `--side previous` when checking the previous snapshot. An index selects only one trial of these two groups. It leaves other groups unchanged. The [archived CSV runs](#archived-csv-runs) predate this trace format.

Replay requires every planned trial and arm, successful focused test transcripts and matching test snapshots where applicable. It derives trial metrics from compressed observations, checks the saved JSON, then compares the recomputed pair differences, group evidence and Markdown summary. A mismatch or missing file exits unsuccessfully. New runs hash raw traces, test transcripts, snapshots and host metadata in `raw.sha256`. This detects changes relative to the saved manifest. Establishing provenance requires a separately trusted copy of the manifest. Replaying observations cannot certify how a benchmark was originally executed.

## Launch a comparison across two snapshots

This optional step requires two independently available source directories. Skip it if you only have this release. The [comparison script](compare.sh) expects compatible `app/`, `receiver/`, `scripts/`, `tests/` and `sql/` trees, the shared driver interface and a new output path. Replace the example directories with the actual snapshots you intend to compare.

```sh
sh experiments/compare.sh active_tenants /path/to/v4 /path/to/v5 /tmp/webhook-matched
sh experiments/compare.sh admission /path/to/v3 /path/to/v4 /tmp/webhook-admission
```

It copies the runtime, tests, dependencies and SQL from each snapshot into a separate directory, then uses this revision's lab driver and container build recipe on both. It keeps both source trees and runs three matched pairs in alternating order. Each output has its own replay command, for example `.venv/bin/python -m experiments.replay /tmp/webhook-matched/pair-0-previous`. Review the two `evidence.json` files per index before computing a difference. Inspect checks, stable publication keys, sizes, quotas, offered workload and any rejections. A pair of successful processes by itself cannot establish that the workloads matched.

## Workloads

### 1. Atomic fan-out

[Concurrent publishers](../tests/test_intake.py) wait on the same tenant row in separate database sessions. They submit identical bodies or bodies differing by a trailing newline. The tests check receipt ordering, exact and wildcard routing, later subscription changes and the token debit. Failure injections interrupt fan-out before the second delivery, after the debit and after the global reservation. [Routing tests](../tests/test_subscriptions.py) also check stored bytes for four event types and eight deliveries. Inspect the [test transcript](results/verification/ingestion.txt) and [quota snapshots](results/verification/ingestion.jsonl).

### Concurrent admission

The commands below run three separate checks for ingestion, overload and concurrent publication. The [V3 baseline](#v3-admission-before-per-tenant-locking) records earlier functional checks.

The [queue tests](../tests/test_queue.py) exercise contention beyond the sampled waits. They hold each counter through two 50 ms scheduler lock timeouts, check that the expired lease and open attempt are intact, then release the lock and sweep again before the deadline. A second jitter draw would change a terminal decision into a retry.

```sh
ROOT=$(mktemp -d /tmp/webhook-admission-XXXXXXXX)
ROOT=$(cd "$ROOT" && pwd -P)
python3 experiments/run.py --experiment ingestion --mode quick --output "$ROOT/ingestion"
python3 experiments/run.py --experiment overload --mode quick --output "$ROOT/overload"
python3 experiments/run.py --experiment admission --mode quick --output "$ROOT/quick"
python3 experiments/run.py --experiment admission --mode benchmark --trials 3 --seed 20261202 --output "$ROOT/benchmark"
```

These commands measure the current sender. For a V3 and V4 comparison, use [two snapshots](#launch-a-comparison-across-two-snapshots) with the same driver. The script labels the runs `previous` and `current`, alternates which runs first and pairs each seed by trial index. A baseline label alone does not change the implementation.

Each [driver](admission.py) case uses a fresh `Lab`, the four-connection API pool, and [workload.publish](workload.py) over HTTP. One event has one destination and a seeded 256-byte payload. Rate, burst, tenant backlog and global backlog are each 100,000. The admission group adds Gamma and Delta only to its disposable fixtures. For each timed case, queue 48 events then time 64 in quick mode, or queue 320 then time 480 in benchmark mode. Keys and payload numbers follow the same plan in both snapshots. Thread scheduling and generated row IDs can vary.

| Case | What runs |
|---|---|
| `probe` | Separate two-event check. Hold Alpha's tenant row and observe its blocked publisher with `pg_blocking_pids` before launching Beta. In V3, Beta waits on the global guard held by Alpha. From V4 onward, Beta's event must be visible from another session while Alpha is still blocked. Both must ultimately commit. |
| `hot_serial`, `hot_concurrent` | Only Alpha publishes, first with one publisher and separately with four. Dispatch stays off throughout. |
| `independent_serial`, `independent_concurrent` | One thread rotates through four tenants or four threads publish one tenant each. Dispatch stays off. The live overload helper `offers()` would start dispatch. |
| `mixed` | Start the dispatcher after preload and observe a claim before starting four independent publishers. Require committed settlements during publication. Drain and reconcile attempts, HTTP calls, inbox entries and effects separately. |

In `admission-{trial}-{case}.raw.json.gz`, match offers to event keys, tenants, digests and receipt destinations. Check the initial and final backlog and, for mixed dispatch, the snapshot immediately after publication. Each observation compares grouped ready and leased rows to both counter levels in one statement wherever those columns exist. These scans are outside timed publication. The [overload checks](#4-overload-and-rate-limits) separately exercise binding caps. V4 and V5 lock the tenant before the guard, so independent preparation can overlap. Even a short global update serializes commits and competes with terminal releases. A single hot tenant still queues locally.

Each case has a JSON report. `SUMMARY.md` lists the metrics. `/results/evidence.json` contains the group, side (default `current`), actual trial count, named Boolean checks and flat metric medians. In an `all` run the group uses `admission.evidence.json` to preserve failover evidence.

- `committed_events_per_s` divides stored timed events by `window_s`, from first timed request start through last response on the lab monotonic clock. Response p50/p95 use nearest ranks in milliseconds across timed requests. Counts include rejections per reason. The workload has no intended rejections. A missing commit, partial receipt or loss of accounting fails the run.
- Lock samples use `pg_stat_activity` in the sender database with a 5 ms wait between polls plus query and scheduling time. For API and scheduler sessions separately, observations sum the number waiting on a lock at each poll, peak is the largest observed number and ratio is the fraction of polls with any wait. A long wait can appear more than once. Short waits and true peaks can be missed. These samples give neither distinct lock counts nor time spent waiting.
- Mixed settlement counts and rates use post-commit scheduler markers in the publication window, including preload completions. Drained deliveries/s use dispatcher release to the last terminal write, a pre-commit timestamp. Keep mixed throughput separate from publication-only results.

### 2. Crash recovery and lost replies

In `crash.raw.json.gz`, one worker holds a two-second lease. The receiver gates the reply after commit. The lab kills the dispatcher, releases the gate and restarts the dispatcher. Compare `before_kill` and `committed` with the attempt, inbox and business records for that delivery.

In `lost-reply.raw.json.gz` and `dead-with-effect.raw.json.gz`, the receiver delays the first reply for six seconds after commit. The sender has a five-second read timeout. The latter case allows only one claim with a one-second lease, so the late result must leave the terminal state intact.

### Automatic dispatcher failover

The [V5 failover results](results/verification/evidence.json) distinguish lock acquisition from the time it takes to finish the original delivery. The [V1 recovery baseline](#v1-recovery-before-standby-election) used a scripted restart.

Run the three crash cases first. Then compare scripted restart with standby takeover and simulate loss of the database session. Each failover invocation runs every case once per trial.

```sh
ROOT=$(mktemp -d /tmp/webhook-failover-XXXXXXXX)
ROOT=$(cd "$ROOT" && pwd -P)
python3 experiments/run.py --experiment crash --mode quick --seed 20261202 --output "$ROOT/crash"
python3 experiments/run.py --experiment failover --mode quick --seed 20261202 --output "$ROOT/quick"
python3 experiments/run.py --experiment failover --mode benchmark --seed 20261202 --output "$ROOT/benchmark"
```

In every case the receiver's `gate_once` holds Alpha's first reply after the inbox key and effect commit. The lab verifies the open first attempt and live lease before injecting the fault. The automatic cases start a named standby on the existing release file and wait for its failed lock attempt **before** publishing Alpha. That same backend must win the lock without another launch.

| Case | Fault and replacement | Capacity check |
|---|---|---|
| `restart` | SIGKILL, release the reply, then start a new process as in the original crash script. | One worker. Beta queues behind the live Alpha lease. |
| `sigkill` | SIGKILL and release the reply. The waiting process takes over. | Same one-worker test. Beta must wait until lease expiry. |
| `session_loss` | Terminate only the recorded leader backend in the disposable sender database. Keep its HTTP reply gated through the retry. | Two workers. Publish Beta immediately after termination. Its first claim must precede Alpha's lease expiry. |

The matched SIGKILL arms alternate order across trials and use the same payloads, quotas, seed, FIFO, two-second lease, 20 claims, 0.1/1 s retry base/cap, 10 ms poll and zero header delay. Both add a queued Beta delivery to the original one-target script. The separate session-loss case measures spare capacity and includes Beta's publication time. The old process must drain and discard claim 1's result, then exit with a database error. The killed process has no result to settle.

Each `failover-{trial}-{case}.raw.json.gz` retains separate `sender` (leader) and `successor_trace` records, backend PIDs, the fault timestamp, gate observations, exit codes and all sender and receiver rows. Join `target_id` to the two attempts, two verified requests and single inbox key. Alpha is the only delivery to its endpoint, so its one business effect can be checked independently of Beta. The [receiver test](../tests/test_receiver.py) also presents claim 1's late result through a healthy lock holder after claim 2 is live and checks that both the delivery and attempt history stay unchanged.

The per-case JSON and `SUMMARY.md` show each trial. `evidence.json` in the output directory (`/results` inside the lab) records `WEBHOOK_SIDE` (default `current`), completed trial count, named checks and per-case medians. The `sigkill_minus_restart_` metrics are medians of within-trial differences. Negative values mean shorter intervals with the waiting standby. Suffix `_count` denotes counts and `_s` denotes seconds. All timing intervals below use the same PostgreSQL server clock. The fault origin is sampled immediately before the signal or backend termination request. SQL write timestamps precede commit.

| Interval | Endpoints |
|---|---|
| `fault_to_promotion_s` | Fault to successful lock query. Scripted restart includes launching the process. Promotion precedes HTTP client initialization. |
| `fault_to_first_unrelated_claim_s` | Fault to Beta's first `claimed_at`. |
| `expiry_to_reclaim_s` | Alpha's original `lease_until` to claim 2's `claimed_at`, including sweep delay and jitter. |
| `fault_to_recovery_s` | Fault to Alpha's successful `terminal_at`. |
| `exit_to_restart_release_s`, `restart_release_to_recovery_s` | Observed process exit to the script's release of the ready replacement, then release to Alpha's success. The crash workload also records these intervals. |

For session loss, `overlap_observed_count` is 1 when the receiver records the second verified Alpha arrival between the original worker's call and result markers, otherwise 0 (unobserved). The evidence file totals this count across trials. This check uses the lab container's common monotonic clock. The receiver sees a delivery ID, never a claim number. A client read timeout can end the first operation early. The scheduler lock cannot bound physical HTTP concurrency after session loss. Inbox retention protects only the receiver's local effect. A waiting process cannot replenish the pair or evict a hung session that still owns the lock.

### 3. Tenant scheduling

`scheduling-{trial}-{fifo,fair}.raw.json.gz` compares FIFO with round-robin. Alpha and Beta delay headers by 60 and 5 ms respectively. Both caps stay at eight. Compare first selection, p95 claim wait, success latency and throughput. [Scheduling tests](../tests/test_scheduling.py) cover wraparound, idle tenants and retries.

### Active tenant scheduling

The [sparse case](results/verification/active-0-sparse.json) registers 128 tenants but queues work for two. The [dense case](results/verification/active-0-dense.json) gives all 128 tenants work. Compare query counts and waiting time separately from delivery throughput.

V5 searches past the last committed tenant and wraps through that tenant if the first query misses. Each borrowing priority takes at most two candidate SELECTs per selection, or one with a fresh cursor. The [V4 scheduling baseline](#v4-scheduling-before-active-tenant-selection) probed one registered tenant per transaction.

```sh
ROOT=$(mktemp -d /tmp/webhook-active-XXXXXXXX)
ROOT=$(cd "$ROOT" && pwd -P)
python3 experiments/run.py --experiment active_tenants --mode quick --output "$ROOT/quick"
python3 experiments/run.py --experiment active_tenants --mode benchmark --trials 3 --seed 20261202 --output "$ROOT/benchmark"
for group in scheduling borrowing isolation circuits
do
  python3 experiments/run.py --experiment "$group" --mode quick --output "$ROOT/$group"
done
```

The [two-snapshot script](#launch-a-comparison-across-two-snapshots) runs the same workload against separate implementations. In benchmark mode with `--trials 3`, `WEBHOOK_TRIAL_INDEX` selects one index from 0 to 2 and the seed is 20261202 plus the index. Without an index, the driver runs all requested trials.

The [driver](active_tenants.py) extends the private fixture before bootstrap with unique tokens, matching credential hashes and signing keys. Extra UUIDs use the same namespace as Alpha and Beta with names `tenant2` through `tenant127`. The application permits at most 128 tenants. Each case has fresh databases, eight workers, both hard caps eight, no borrowing or circuits, a 10 ms poll and 5 ms header delay per endpoint. All cases use fair scheduling, seeded 256-byte payloads, one endpoint per active tenant and preloaded queues.

This group uses 30-second leases. Before timing, the measured scheduler sets its session's idle-in-transaction timeout to 20 seconds to tolerate lab pauses between statements. The current scheduler uses a 3-second statement timeout and a 50 ms lock timeout. Earlier runs used 500 ms for the lock timeout. Extra claims, missed eligible work and process failures invalidate the run. The raw trace records database exception classes and SQLSTATEs if the dispatcher fails during the run.

| Case prefix | Registered | Work |
|---|---:|---|
| `sparse2`, `sparse16`, `sparse64`, `sparse` | 2, 16, 64, 128 | Alpha and Beta split 64 events in quick mode or 256 in benchmark mode. |
| `dense` | 128 | Every tenant has two events in both modes. |
| `*_idle` | Same as parent | Observe the first five complete empty polls after the final settlement, with the cursor retained. |
| `sparse_delayed` | 128 | Before timed release, move every due time to its deadline in the disposable database. Observe five polls with positive backlog and zero eligible rows. Restore acceptance times and start a fresh dispatcher. |

In each `active-{trial}-{case}.raw.json.gz`, compare the preloaded `ready` rows with `sender` claims. With caps equal to the pool size, every tenant with remaining rows fits at every free slot. The oracle takes one oldest row per active UUID per round. The per-case JSON includes `active_tenants.claim_order` by stable publication key. Match these keys, seeds, payload digests, settings, delays and quotas across snapshots. Delivery UUIDs and worker completion times can differ. Each run checks order, progress, both backlog counters, SQL accounting and the existing end-to-end reconciliation of attempts, calls and receiver effects.

`/results/evidence.json` records the group, side, number of trials, named checks and flat metric medians. An `all` run writes `active_tenants.evidence.json` alongside the earlier groups. Compare at least three complete pairs by trial index. Require lower **`sparse_candidate_selects_per_claim`** with unchanged stable order and progress. Report dense regressions separately. A dense ring can already give V4 a hit on the next tenant, while V5 binds the roster and may do more work per SELECT.

- `scheduler_poll` records each `claim_next` duration and executed candidate count, including misses and wrap. The busy window runs from the first step through the step settling the last future, including unsuccessful selections during drain. Divide all busy-window candidate SELECTs by committed claims. The resulting ratio can exceed the number of SELECTs for any one successful claim. V5 checks at most two candidate SELECTs per selection in these single-priority cases. [Borrowing tests](../tests/test_borrowing.py) count each distinct priority separately.
- `scheduler_sql_per_claim` counts all explicit scheduler execute calls during those steps, including lease reads, sweeps, selection, claim writes, settlements and counter releases. Transaction contexts are counted separately in `transactions_per_claim`. Driver-generated transaction control, election, observer SQL, diagnostics and HTTP service SQL are outside the statement count. Empty intervals report per-poll averages.
- `selection_p95_ms` is the nearest-rank monotonic time for a full selection including any claim commit. Waits in seconds run from database release to the first claim overall, the slowest tenant's first claim and the p95 across deliveries. Successes/s use release through the final terminal write. `max_gap_turns` counts other starts while eligible, including the initial wait. SQL timestamps precede commit. Release-based waits include the dispatcher checking for the release file at 10 ms intervals. Each idle and delayed p95 is the maximum of just five selections. Instrumentation adds overhead.
- The 128-tenant sparse trace saves the actual first candidate SQL and parameters from a cursor immediately before the first active tenant UUID. After updating statistics, the lab replays it with `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` on the scheduler session for delayed and due rows. Inspect `delayed_plan` and `sparse_plan` for index choice, filters, loops, sort method and space. Summaries include shared blocks, planning and execution ms, estimated filtered rows (rounded per-loop counts times loops) and sort node counts and total planner costs including their children. Plans are single samples with warmed data. The ordinary ordering matches `ready_tenant`, but exclusions, delayed rows and the [overdue sibling rule](../DESIGN.md#dynamic-capacity-borrowing) can add scans or sorting. The query bound gives no fixed execution time.

#### Reading the plans

In the [included sparse trial](results/verification/active-0-sparse.json), the due plan filtered zero rows and needed no sort. When all 64 deliveries were delayed, the plan filtered 64 rows and used one sort node. The bound on candidate queries applies per priority level. PostgreSQL can still examine many rows in one statement. See the [earlier plan comparison](#interrupted-v4-and-early-v5-plan-comparison) for a different workload.

### 4. Overload and rate limits

`capacity-{trial}.raw.json.gz` measures 64 preloaded jobs with four workers and a 60 ms delay. Each `overload-{trial}-{free,bounded}.raw.json.gz` pair replays one schedule at 0.5×, 2× and 0.5× that rate for four seconds per stage (two in quick mode). Each stage rounds the offer count down. Tenants alternate except for a 4:1 Alpha skew during overload. Eight publishers allow 16 pending requests.

If all 16 slots are occupied, the driver waits for the first completion until 500 ms past the offer's original due time. If still full it records a `driver_full` miss. The driver never retries a sent request or shifts the schedule. Brief stalls can bunch later sends and delay samples. Compare `lateness_p95` and `lateness_max` in seconds from scheduled time to actual request start. The report excludes pairs with different sent keys or payloads.

The bounded arm limits outstanding deliveries to 12 per tenant and 18 globally. Both limits are nonbinding in the free arm. Rate tokens stay nonbinding. Each overload sample checks the observed caps and, where available, compares both stored counters to grouped ready and leased rows in the same statement. Changes between samples can go unobserved. Compare refusals alongside latency because admission changes which events reach the queue.

`overload.jsonl` records simultaneous last-slot races. `bucket.raw.json.gz` isolates rate admission with a two-token burst and one token/s refill. It records the balance and refill time through exhaustion, rejection, a duplicate 202 and refill.

### 5. Slow destinations

With FIFO and 60/5 ms delays, reduce one cap from eight to two. `tenant-{trial}-{free,capped}.raw.json.gz` separates slow Alpha from healthy Beta. `endpoint-{trial}-{free,capped}.raw.json.gz` puts both endpoints under Alpha and measures `alpha.fast` separately. [Expiry tests](../tests/test_dispatcher.py) in `isolation.txt` check that an expired lease cannot free a running worker or permit overlapping calls for the same delivery.

### Dynamic capacity borrowing

A hard cap can leave workers idle after the healthy tenant drains. Compare three policies under fair scheduling with the same workload. The [V2 isolation baseline](#v2-isolation-before-capacity-borrowing) used FIFO and belongs to a separate experiment.

```sh
ROOT=$(mktemp -d /tmp/webhook-borrowing-XXXXXXXX)
ROOT=$(cd "$ROOT" && pwd -P)
python3 experiments/run.py --experiment borrowing --mode quick --seed 20261202 --output "$ROOT/quick"
python3 experiments/run.py --experiment borrowing --mode benchmark --seed 20261202 --output "$ROOT/benchmark"
```

Each invocation runs the [worker occupancy checks](../tests/test_borrowing.py), then one trial in quick mode or three in benchmark mode. Each trial compares `static2` (hard 2/2), `dynamic` (hard 8/8, soft 2/2) and `static8` (hard 8/8). Reverse that order on odd trials. Each arm has eight workers, the same seed plus trial index, 256-byte payloads, quotas and 60 ms slow / 5 ms fast header delays. The [report](borrowing.py) compares the actual dispatcher settings and workload inputs, checks hard peaks, requires eight registered slow futures for dynamic solo, and verifies that returning work starts before the slow backlog empties with borrowing.

- `solo` preloads 48 Alpha slow jobs (240 in benchmark mode). `tenants` and `siblings` also preload 16 fast jobs (80 in benchmark mode) for Beta or Alpha respectively.
- `returning_tenant` and `returning_sibling` publish those fast jobs live after observing the initial slow fill, two registered futures for `static2` and eight otherwise. The trigger depends on occupancy. Actual publication times vary. Healthy p95 wait to first claim and completion to success use dispatcher release for preloads and individual database acceptance for live jobs.
- Starts use committed claim order, reconciled against registrations and HTTP calls. A gap counts consecutive other starts while a tenant or endpoint has visible work below both hard caps. A 202 must precede the previous future marker (or release for the first turn), so races can undercount live gaps. These successful single-attempt runs have no circuit pauses or inherited leases. The [tenant progress bound](../DESIGN.md#dynamic-capacity-borrowing) does not apply to sibling gaps.

Raw `borrowing-{case}-{trial}-{arm}.raw.json.gz` files retain offers, settings, traces and database rows. `SUMMARY.md` lists each arm, failures, unfinished work and median paired changes. `evidence.json` records the side, trial count, checks, arm medians and medians of within-trial dynamic minus static differences. In an `all` run, borrowing uses `borrowing.evidence.json` to preserve failover evidence.

Successes/s run from release to last terminal write. Busy worker-seconds sum future registration to removal. Idle worker-seconds are the remainder of eight times the release-to-last-removal window. Utilization is the busy fraction of that capacity. These include time waiting for workers, HTTP and scheduler cleanup. Occupancy measures registered futures. It cannot establish CPU utilization or simultaneous HTTP calls. Suffixes `_s`, `_per_s`, `_ratio`, `_turns` and `_count` denote seconds (worker-seconds for busy and idle), rates, fractions, bypassed starts and counts. Compare utilization with healthy latency because borrowed calls can delay returning work. Quick runs are functional checks only.

### 6. Endpoint outage

`circuits-{trial}-{off,on}.raw.json.gz` compares the breaker disabled and enabled during a 2.5-second Alpha outage. Both arms delay headers by 100 ms for Alpha and 5 ms for Beta. PostgreSQL sets `outage_start` at release. Verified 503s use `outage_start ≤ decided_at < outage_end`, before business processing and header delay. The [dispatcher tests](../tests/test_dispatcher.py) in `circuits.txt` cover older results, submission failures, stale probes and uncertain commits.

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

## Benchmark conditions

**Historical Docker run.** These conditions and the [results below](#benchmark-results) describe an earlier implementation. All policy pairs used the same sender build. The experiment predates standby failover, capacity borrowing, concurrent admission and active tenant scheduling. The published V5 verification files and the older CSV archives are separate datasets.

The benchmark completed in 286 seconds with 39 focused test cases, 37 lab traces and 15 matched pairs. The 84 original output files are outside this repository. The SHA-256 of their `raw.sha256` manifest is `5de95ee8611b1d457332987e6214e7acd88dfa5d10b550e3c6b3f57a1ad6efa7`. The historical archive uses its own manifest format.

- **Host.** Docker Desktop on Apple M4, 10 logical CPUs and 16 GiB RAM. The lab had 4 CPUs and 2 GiB, PostgreSQL 2 CPUs and 1 GiB. The run used Python 3.12.12. PostgreSQL 17.7 ran with fsync, synchronous commit, full-page writes and checksums enabled.
- **Workload.** The workload used 256-byte typed JSON, one destination per lab event and seeded payloads and retry jitter. Preloaded comparisons queued 240 slow then 80 healthy events (48 and 16 in quick mode). Release follows readiness with no warm-up. Timing, UUIDs, calibration and completion order can vary.
- **Defaults.** FIFO, eight workers, both concurrency caps eight, circuits disabled, threshold four, cooldown one second, lease 15 seconds, 20 claims, start horizon 300 seconds, retry base/cap 0.1/1 second and poll interval 10 ms. Rate, burst and both backlog limits are 100,000 unless specified. Focused tests use their own quotas.
- **Pairing.** Both arms use seed 20261202 plus the trial index. The baseline runs first in trials 0 and 2, second in trial 1. Ordered offers, payload digests, relative due times, sent flags, delays, quotas and settings must match outside the policy under test. Only complete pairs with valid traces contribute to the comparison.

## Benchmark results

These figures come from the [historical Docker run](#benchmark-conditions). Use the [V5 verification summary](results/verification/SUMMARY.md) for the observations that can be replayed from this checkout.

All 11,606 planned offers reached the API. Publishers received 11,094 HTTP 202s including one duplicate, 469 HTTP 429s and 43 HTTP 503s. The outage counts below measure a separate stream of requests from dispatcher to receiver.

Of 11,093 logical deliveries, 11,092 succeeded and the one-claim case ended dead. None were censored or unclaimed. The 37 traces recorded 11,647 claims, 11,647 outbound calls, 11,646 worker results and 11,647 verified arrivals. The killed worker never returned a result. The receiver committed 11,093 inbox keys and 11,093 effects.

**Admission.** The duplicate race returned 202/202 for matching bytes and 202/409 for differing bytes. Each race admitted one event, two destinations and one debit. Both injected failures left zero event and delivery rows and unchanged balances.

**Recovery.** The dispatcher exited with SIGKILL before the receiver released the first reply. Claim 2 for the same delivery started 0.030787 s after lease expiry and succeeded 1.653779 s after restart release. Two verified arrivals produced one inbox key and one effect. The sender timed out after 5.004 s in each delayed-reply case. Only the case with remaining budget retried.

### Policy comparisons

Each arm shows the median of three trials. The last column shows the median and range of **within-pair** differences (comparison minus baseline). These can differ from the difference of the displayed medians. Percentage reductions use `100 × (baseline − comparison) / baseline` within each pair with a positive baseline. Times are seconds and throughput is successes/s. Values are rounded once after aggregation. The original per-trial data are in a separate archive.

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

### Scheduler checks

All 37 final dispatcher stops completed within 12 seconds. Each trace recorded `dispatcher_done` with zero pending futures and a separate `stopped` timestamp after child exit. All 11,647 calls followed registration, including nine probes after the transition to HALF_OPEN. The preloaded scheduling, cap and calibration traces confirmed 5,952 selections of the oldest eligible delivery.

Separate fault tests exercised [SIGTERM during idle polling](../tests/test_dispatcher.py) and [thread startup failure after enqueue](../tests/test_receiver.py). Each idle child exited with code 0 and released the advisory lock. In the submission test the registered worker returned 204. The rejected probe produced zero arrivals, inbox rows or effects. Its circuit stayed OPEN and its first claim remained leased for recovery.

These tests cover specific interleavings. In-flight HTTP and polling can delay shutdown. Three local trials per policy cannot establish production capacity or isolate the performance impact of scheduler changes.

## Historical results

### Earlier scheduler benchmark

An earlier scheduler build exceeded the 12-second dispatcher exit wait in `overload-0-free`. All 626 deliveries had succeeded and no futures remained, but there was no `dispatcher_done` record or bounded partner. The cause remains unknown because no child stack was captured. The entire invocation was excluded.

The repeat on unchanged source completed all 15 pairs. The medians below come only from that repeat. A separate 152-file manifest covers both invocations and a quick check (SHA-256 `b25d09e9a31a5d76aaa2c971fd8c43866f2f08b892b47ee9ebbcb571b83cd31d`).

| Comparison | Historical median |
|---|---:|
| FIFO → fair, Beta success p95 | 3.048 → 1.496 s |
| Free → bounded, sampled backlog peak | 193 → 18 |
| Tenant cap 8 → 2, Beta success p95 | 2.989 → 1.149 s |
| Endpoint cap 8 → 2, fast sibling success p95 | 2.997 → 1.149 s |
| Breaker off → on, verified outage 503s per 240 Alpha deliveries | 176 → 13 |

Two corrections apply to the original report. Fair Alpha throughput rounds to **110.83 successes/s** from 240 / 2.165383. Median time from the last publisher start to final future removal or expiry was **1.551 → 0.087 s**. Time to `dispatcher_done` was **1.585 → 0.122 s**. Neither interval measures process exit.

### Archived CSV runs

The [quick summary](results/quick/SUMMARY.md) and [benchmark summary](results/benchmark/SUMMARY.md) describe a still earlier implementation. The [quick](results/quick/host.json) and [benchmark](results/benchmark/host.json) host records retain the original source identifier and `dirty: true`. That flag means the working tree contained local changes. The identifier alone cannot reconstruct the tested source and is not a revision to check out here.

Both archives keep the original CSV files, JSON, summaries and transcripts. Their test counts, timing definitions and workloads belong to those runs. They predate the current replay format. Use [results/verification](results/verification/SUMMARY.md) for offline replay.

### Earlier development baselines

These notes summarize development runs made with earlier source snapshots. The original snapshots and complete traces for these comparisons are outside this repository. Version labels identify the tested design. All instructions in [Workloads](#workloads) run the current implementation unless two source directories are explicitly supplied.

#### V1 recovery before standby election

The V1 baseline passed 131 tests. Crash and lost-reply each succeeded with two verified arrivals and one effect. Dead-with-effect ended dead with one arrival and one effect. In that run's `crash.raw.json.gz`, observed exit to scripted restart release took **0.716344 s**, restart release to target success took **1.301226 s** and expiry to claim 2 took **0.035477 s**. V1 had no waiting standby or promotion timestamp.

#### V2 isolation before capacity borrowing

The V2 isolation baseline passed four checks. All 64 deliveries succeeded in each arm. The table records one FIFO trial with eight workers. Healthy completion starts at acceptance and includes preload time.

| V2 workload | Tenant / endpoint hard caps | Successes/s | Idle worker-s | Healthy p95 wait from release (s) | Healthy p95 completion (s) |
|---|---|---:|---:|---:|---:|
| Two tenants | 8 / 8 | 128.78 | 0.48121 | 0.48599 | 1.2457 |
| Two tenants | 2 / 8 | 35.099 | 11.018 | 0.11090 | 0.85443 |
| Siblings | 8 / 8 | 130.48 | 0.45173 | 0.48064 | 1.1970 |
| Siblings | 8 / 2 | 37.047 | 10.353 | 0.10512 | 0.81991 |

After the healthy jobs finished, the cap of two left six workers idle. The V2 run had no separate single-endpoint case. Its FIFO numbers cannot isolate the benefit of borrowing under fair scheduling.

#### V3 admission before per-tenant locking

The V3 baseline passed five ingestion checks with one warning in 0.80 s. V3 predates the publication workload, so those checks do not establish a throughput improvement. A matched comparison requires separate V3 and V4 source trees.

#### V4 scheduling before active tenant selection

The V4 baseline passed two scheduling checks with one warning. Both policies completed 64 deliveries with zero dead or censored. FIFO achieved 106.58 successes/s and fair 64.458. Beta's p95 wait from release was 0.58677 s and 0.56789 s respectively. This single comparison used two registered tenants and had no SQL counters.

V4 rotated the full roster and opened a claim transaction for every tenant it probed. In the launcher's V4 trial 0 with only Alpha and Beta active, the first four turns were Beta, Alpha, Beta, Alpha at every size. The corresponding candidate SELECT counts were `1, 1, 1, 1` with two tenants and `114, 4, 124, 4` with 128. Each subsequent empty poll took 2 or 128 probes respectively.

#### Interrupted V4 and early V5 plan comparison

An earlier PostgreSQL 17.7 run used 256 deliveries, seed `20261202` and the original scheduler timeouts. It stopped during trial 2. The plans below came from its first sparse trial. They are separate from the 64-delivery [V5 quick trial](results/verification/active-0-sparse.json).

| Candidate | Delivery index | Rows removed by delivery filter | Shared hits / reads | Sort nodes |
|---|---|---:|---:|---:|
| V4 due | `ready_global` | 128 | 9 / 0 | 0 |
| V5 due | `ready_tenant` | 0 | 6 / 0 | 0 |
| V4 delayed | `ready_global` | 256 | 9 / 0 | 0 |
| V5 delayed | `ready_tenant` | 256 | 12 / 0 | 0 |

The earlier V5 scan for due work found the first eligible row in index order. With every due time in the future it still checked the entire delayed backlog. None of these four plans incurred an explicit sort. Dense throughput fell in both completed pairs of this interrupted attempt despite fewer probes.
