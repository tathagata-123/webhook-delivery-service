# Historical audit index

For measurements of the corrected scheduler, see the [current campaign](README.md#campaign-record). The following evidence predates the formal revalidation. All directories except the linked Git archives are in the external evidence store.

## Phase 09

The clean source was `aafde80e8f2d4ebc0af7f85cc37039a3bbebb2b3`. In `phase09-XOefOlkH/`, the first `benchmark/` stopped at the 12-second dispatcher exit wait in `overload-0-free`. All 626 deliveries had succeeded and zero tracked futures remained, but there was no `dispatcher_done` record or bounded partner. The missing stack leaves the exact cause unknown. The entire invocation remains excluded. Keep `benchmark.log`, the failure JSON and the compressed trace together.

The unchanged `benchmark-repeat/` completed all 15 pairs. It is the sole source of the Phase 09 figures below. The original documents are available at `8717ca82ff0885e30cbfeeadefbd110a1c56112f`. The Phase 09 `raw.sha256` manifest covers all 152 files across the two formal invocations and a separate quick check.

| Historical measurement | Phase 09 median |
|---|---:|
| FIFO → fair, Beta success p95 | 3.048 → 1.496 s |
| Free → bounded, sampled backlog peak | 193 → 18 |
| Tenant cap 8 → 2, Beta success p95 | 2.989 → 1.149 s |
| Endpoint cap 8 → 2, fast sibling success p95 | 2.997 → 1.149 s |
| Breaker off → on, verified outage 503s per 240 Alpha deliveries | 176 → 13 |

Two corrections apply to the historical report. Fair Alpha throughput was **110.83 successes/s**, rounding the median 240 / 2.165383 once. From the last publisher start, median time to the final future removal or expiry was **1.551 → 0.087 s**. Time to `dispatcher_done` was **1.585 → 0.122 s**. Neither interval measures process exit. The sampling guard sets a minimum 50 ms between sample starts.

## Phase 10 and scheduler corrections

The independent audit in `phase10-SY0tC1Za/PHASE10.md` reproduced an idle signal-handler deadlock and a signed HTTP request after failed pool submission. The deadlock is consistent with the Phase 09 timeout, whose cause remains unconfirmed. The audit also identified the precision and timing issues above.

The corrective report in `correction-ba0809e-IXDajHU1/CORRECTION.md` records both reproductions, regression tests and the shutdown flag and registration gate committed at `ba0809e5e12a6d1594095047c81ea758ebc06b42`. Its quick checks were functional tests. Only the [new formal campaign](README.md#reconciled-results) supplies current performance figures.

## Earlier Git archives

The archived [quick](results/quick/host.json) and [benchmark](results/benchmark/host.json) host records both set `dirty` to true at `130326831371eb10ce8972b8d29d714ca881a925`. The [quick summary](results/quick/SUMMARY.md), [benchmark summary](results/benchmark/SUMMARY.md), [startup record](results/startup-verification.json) and [reconciliation](results/verification.json) document earlier code and workloads.
