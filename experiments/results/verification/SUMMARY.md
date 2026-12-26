# Local evaluations

Seconds, deliveries/s and slot-seconds. Sampled backlog peaks are lower bounds.
Circuit detection uses committed settlements with finished_at as a pre-commit proxy. A dash means unobserved.

- borrowing checks — 42 passed, 1 warning in 9.49s
- circuits checks — 34 passed, 32 deselected, 1 warning in 6.07s
- ingestion checks — 6 passed, 1 warning in 1.33s
- isolation checks — 4 passed, 1 warning in 2.25s
- overload checks — 2 passed, 1 warning in 0.79s
- scheduling checks — 10 passed, 1 warning in 2.72s
- active-0-dense — candidate_selects_per_claim 1.0195, candidate_misses_per_claim 0.019531, scheduler_sql_per_claim 8.3477, transactions_per_claim 2.0078, lease_reads_per_claim 0.16406, sweeps_per_claim 0.16406, selection_p95_ms 10.182, first_claim_wait_s 0.023112, claim_wait_p95_s 2.56, slowest_tenant_first_claim_wait_s 1.3877, successes_per_s 94.451, max_gap_turns 127, idle_candidate_selects_per_poll 2, idle_scheduler_sql_per_poll 4, idle_transactions_per_poll 1, idle_selection_p95_ms 6.631
- active-0-sparse — candidate_selects_per_claim 1.5469, candidate_misses_per_claim 0.54688, scheduler_sql_per_claim 8.9531, transactions_per_claim 2.0312, lease_reads_per_claim 0.20312, sweeps_per_claim 0.20312, selection_p95_ms 9.7417, first_claim_wait_s 0.008595, claim_wait_p95_s 0.55111, slowest_tenant_first_claim_wait_s 0.015909, successes_per_s 108.74, max_gap_turns 1, idle_candidate_selects_per_poll 2, idle_scheduler_sql_per_poll 4, idle_transactions_per_poll 1, idle_selection_p95_ms 4.2191, delayed_candidate_selects_per_poll 2, delayed_scheduler_sql_per_poll 4, delayed_transactions_per_poll 1, delayed_selection_p95_ms 3.6254, plan_filtered_rows_count 0, plan_sort_nodes_count 0, plan_sort_subtrees_planner_cost 0, plan_shared_hits_blocks 6, plan_shared_reads_blocks 0, plan_planning_ms 0.753, plan_execution_ms 0.07, delayed_plan_filtered_rows_count 64, delayed_plan_sort_nodes_count 1, delayed_plan_sort_subtrees_planner_cost 10.36, delayed_plan_shared_hits_blocks 5, delayed_plan_shared_reads_blocks 0, delayed_plan_planning_ms 0.441, delayed_plan_execution_ms 0.067
- active-0-sparse16 — candidate_selects_per_claim 1.5156, candidate_misses_per_claim 0.51562, scheduler_sql_per_claim 8.7969, transactions_per_claim 2.0156, lease_reads_per_claim 0.14062, sweeps_per_claim 0.14062, selection_p95_ms 10.636, first_claim_wait_s 0.010452, claim_wait_p95_s 0.56278, slowest_tenant_first_claim_wait_s 0.01683, successes_per_s 102.93, max_gap_turns 1, idle_candidate_selects_per_poll 2, idle_scheduler_sql_per_poll 4, idle_transactions_per_poll 1, idle_selection_p95_ms 3.1414
- active-0-sparse2 — candidate_selects_per_claim 1.6406, candidate_misses_per_claim 0.64062, scheduler_sql_per_claim 9.3281, transactions_per_claim 2.0781, lease_reads_per_claim 0.34375, sweeps_per_claim 0.34375, selection_p95_ms 8.9735, first_claim_wait_s 0.010575, claim_wait_p95_s 0.47291, slowest_tenant_first_claim_wait_s 0.018555, successes_per_s 126.14, max_gap_turns 1, idle_candidate_selects_per_poll 2, idle_scheduler_sql_per_poll 4, idle_transactions_per_poll 1, idle_selection_p95_ms 2.3944
- active-0-sparse64 — candidate_selects_per_claim 1.5469, candidate_misses_per_claim 0.54688, scheduler_sql_per_claim 8.9531, transactions_per_claim 2.0312, lease_reads_per_claim 0.20312, sweeps_per_claim 0.20312, selection_p95_ms 12.88, first_claim_wait_s 0.010395, claim_wait_p95_s 0.86631, slowest_tenant_first_claim_wait_s 0.017642, successes_per_s 70.446, max_gap_turns 1, idle_candidate_selects_per_poll 2, idle_scheduler_sql_per_poll 4, idle_transactions_per_poll 1, idle_selection_p95_ms 52.469
- admission-0-hot_concurrent — window_s 0.56084, committed_events_per_s 114.11, committed_count 64, response_p50_ms 33.352, response_p95_ms 45.405, rejected_count 0, lock_samples_count 96, rejected_database_unavailable_count 0, rejected_global_backlog_count 0, rejected_server_saturated_count 0, rejected_tenant_backlog_count 0, rejected_tenant_rate_count 0, api_lock_wait_observations_count 141, api_lock_wait_peak_count 2, api_lock_wait_samples_ratio 0.9375, scheduler_lock_wait_observations_count 0, scheduler_lock_wait_peak_count 0, scheduler_lock_wait_samples_ratio 0
- admission-0-hot_serial — window_s 0.4409, committed_events_per_s 145.16, committed_count 64, response_p50_ms 6.1833, response_p95_ms 12.396, rejected_count 0, lock_samples_count 75, rejected_database_unavailable_count 0, rejected_global_backlog_count 0, rejected_server_saturated_count 0, rejected_tenant_backlog_count 0, rejected_tenant_rate_count 0, api_lock_wait_observations_count 0, api_lock_wait_peak_count 0, api_lock_wait_samples_ratio 0, scheduler_lock_wait_observations_count 0, scheduler_lock_wait_peak_count 0, scheduler_lock_wait_samples_ratio 0
- admission-0-independent_concurrent — window_s 0.33377, committed_events_per_s 191.75, committed_count 64, response_p50_ms 18.768, response_p95_ms 33.79, rejected_count 0, lock_samples_count 51, rejected_database_unavailable_count 0, rejected_global_backlog_count 0, rejected_server_saturated_count 0, rejected_tenant_backlog_count 0, rejected_tenant_rate_count 0, api_lock_wait_observations_count 3, api_lock_wait_peak_count 1, api_lock_wait_samples_ratio 0.058824, scheduler_lock_wait_observations_count 0, scheduler_lock_wait_peak_count 0, scheduler_lock_wait_samples_ratio 0
- admission-0-independent_serial — window_s 0.73959, committed_events_per_s 86.535, committed_count 64, response_p50_ms 9.0699, response_p95_ms 22.02, rejected_count 0, lock_samples_count 111, rejected_database_unavailable_count 0, rejected_global_backlog_count 0, rejected_server_saturated_count 0, rejected_tenant_backlog_count 0, rejected_tenant_rate_count 0, api_lock_wait_observations_count 0, api_lock_wait_peak_count 0, api_lock_wait_samples_ratio 0, scheduler_lock_wait_observations_count 0, scheduler_lock_wait_peak_count 0, scheduler_lock_wait_samples_ratio 0
- admission-0-mixed — window_s 0.41694, committed_events_per_s 153.5, committed_count 64, response_p50_ms 19.272, response_p95_ms 50.441, rejected_count 0, lock_samples_count 66, rejected_database_unavailable_count 0, rejected_global_backlog_count 0, rejected_server_saturated_count 0, rejected_tenant_backlog_count 0, rejected_tenant_rate_count 0, api_lock_wait_observations_count 6, api_lock_wait_peak_count 1, api_lock_wait_samples_ratio 0.090909, scheduler_lock_wait_observations_count 10, scheduler_lock_wait_peak_count 1, scheduler_lock_wait_samples_ratio 0.15152, settlements_during_publish_count 33, settlements_during_publish_per_s 79.147, drained_deliveries_per_s 104.78
- admission-0-probe — beta_committed_while_blocked_count 1, beta_waiting_behind_alpha_count 0
- bucket — 3 succeeded, 0 dead, verified arrivals 3, effects 3
- capacity-0 — 64 succeeded, 0 dead, verified arrivals 64, effects 64
- crash — 1 succeeded, 0 dead, verified arrivals 2, effects 1
- dead-with-effect — 0 succeeded, 1 dead, verified arrivals 1, effects 1
- failover-0-restart — from fault to promotion 0.401199 s, Beta claim 1.98032 s, Alpha success 2.009782 s. Expiry to reclaim 0.033934 s. Alpha had 2 attempts, 2 arrivals, 1 inbox key and 1 effect.
- failover-0-session_loss — from fault to promotion 0.009997 s, Beta claim 0.12404 s, Alpha success 1.983008 s. Expiry to reclaim 0.03906 s. Alpha had 2 attempts, 2 arrivals, 1 inbox key and 1 effect. HTTP overlap observed.
- failover-0-sigkill — from fault to promotion 0.009171 s, Beta claim 1.945173 s, Alpha success 1.97443 s. Expiry to reclaim 0.034279 s. Alpha had 2 attempts, 2 arrivals, 1 inbox key and 1 effect.
- lost-reply — 1 succeeded, 0 dead, verified arrivals 2, effects 1

## circuits 0 (off then on)

| Metric | off | on | on − off |
|---|---:|---:|---:|
| alpha.latency_p95 | 4.3594 | 5.4345 | 1.0752 |
| alpha.release_wait_p95 | 0.80358 | 4.0301 | 3.2265 |
| amplification | 3.25 | 0.25 | -3 |
| beta.latency_p95 | 1.5436 | 1.1165 | -0.42707 |
| beta.release_wait_p95 | 0.9498 | 0.49668 | -0.45312 |
| censored | 0 | 0 | 0 |
| dead | 0 | 0 | 0 |
| detection_s | 0.10802 | 1.0524 | 0.9444 |
| distinct_hit | 48 | 12 | -36 |
| idle_slot_s | 2.5202 | 26.49 | 23.97 |
| outage_503 | 156 | 12 | -144 |
| probe_closure_s | — | 0.11908 | — |
| success | 64 | 64 | 0 |
| throughput | 19.062 | 14.549 | -4.5126 |

## endpoint 0 (free then capped)

| Metric | free | capped | capped − free |
|---|---:|---:|---:|
| alpha.fast.latency_p95 | 1.2402 | 1.1019 | -0.13826 |
| alpha.fast.release_wait_p95 | 0.63348 | 0.40321 | -0.23027 |
| alpha.latency_p95 | 1.2614 | 2.7095 | 1.4481 |
| alpha.release_wait_p95 | 0.61466 | 1.8377 | 1.223 |
| alpha.slow.latency_p95 | 1.2694 | 2.7118 | 1.4424 |
| alpha.slow.release_wait_p95 | 0.50279 | 1.8458 | 1.343 |
| censored | 0 | 0 | 0 |
| dead | 0 | 0 | 0 |
| idle_slot_s | 0.7347 | 11.873 | 11.138 |
| success | 64 | 64 | 0 |
| throughput | 97.22 | 32.167 | -65.054 |

## overload 0 (free then bounded)

| Metric | free | bounded | bounded − free |
|---|---:|---:|---:|
| accepted | 276 | 194 | -82 |
| alpha.latency_p95 | 2.0821 | 0.46106 | -1.621 |
| alpha.peak_backlog | 78 | 12 | -66 |
| beta.latency_p95 | 2.0577 | 0.46575 | -1.5919 |
| beta.peak_backlog | 25 | 6 | -19 |
| censored | 0 | 0 | 0 |
| dead | 0 | 0 | 0 |
| drain_s | 1.0305 | 0.083312 | -0.94718 |
| idle_slot_s | 6.0871 | 8.7766 | 2.6895 |
| lateness_max | 0.0042755 | 0.012559 | 0.0082832 |
| lateness_p95 | 0.0023256 | 0.0021177 | -0.00020788 |
| misses | 0 | 0 | 0 |
| other | 0 | 0 | 0 |
| peak_backlog | 97 | 18 | -79 |
| planned | 276 | 276 | 0 |
| recovery_s | — | 0.69248 | — |
| rejected_429 | 0 | 77 | 77 |
| rejected_503 | 0 | 5 | 5 |
| sent | 276 | 276 | 0 |
| success | 276 | 194 | -82 |
| throughput | 39.565 | 32.184 | -7.3805 |

## scheduling 0 (fifo then fair)

| Metric | fifo | fair | fair − fifo |
|---|---:|---:|---:|
| alpha.latency_p95 | 1.4398 | 1.3997 | -0.040144 |
| alpha.release_wait_p95 | 0.59697 | 0.76097 | 0.164 |
| beta.latency_p95 | 1.4579 | 0.9344 | -0.52351 |
| beta.release_wait_p95 | 0.75965 | 0.44238 | -0.31727 |
| censored | 0 | 0 | 0 |
| dead | 0 | 0 | 0 |
| idle_slot_s | 1.4825 | 1.9822 | 0.4997 |
| success | 64 | 64 | 0 |
| throughput | 82.601 | 73.061 | -9.5393 |

## tenant 0 (free then capped)

| Metric | free | capped | capped − free |
|---|---:|---:|---:|
| alpha.latency_p95 | 1.5744 | 2.6349 | 1.0605 |
| alpha.release_wait_p95 | 0.64748 | 1.7402 | 1.0927 |
| beta.latency_p95 | 1.6116 | 0.97427 | -0.63731 |
| beta.release_wait_p95 | 0.84276 | 0.2425 | -0.60026 |
| censored | 0 | 0 | 0 |
| dead | 0 | 0 | 0 |
| idle_slot_s | 1.752 | 11.326 | 9.5738 |
| success | 64 | 64 | 0 |
| throughput | 73.934 | 33.537 | -40.397 |

## Paired differences

Median [minimum, maximum] across included pairs.

- circuits.alpha.latency_p95 (1) +1.0752 [+1.0752, +1.0752]
- circuits.amplification (1) -3 [-3, -3]
- circuits.beta.latency_p95 (1) -0.42707 [-0.42707, -0.42707]
- circuits.detection_s (1) +0.9444 [+0.9444, +0.9444]
- circuits.idle_slot_s (1) +23.97 [+23.97, +23.97]
- circuits.throughput (1) -4.5126 [-4.5126, -4.5126]
- endpoint.alpha.fast.latency_p95 (1) -0.13826 [-0.13826, -0.13826]
- endpoint.alpha.latency_p95 (1) +1.4481 [+1.4481, +1.4481]
- endpoint.alpha.slow.latency_p95 (1) +1.4424 [+1.4424, +1.4424]
- endpoint.idle_slot_s (1) +11.138 [+11.138, +11.138]
- endpoint.throughput (1) -65.054 [-65.054, -65.054]
- overload.alpha.latency_p95 (1) -1.621 [-1.621, -1.621]
- overload.beta.latency_p95 (1) -1.5919 [-1.5919, -1.5919]
- overload.idle_slot_s (1) +2.6895 [+2.6895, +2.6895]
- overload.throughput (1) -7.3805 [-7.3805, -7.3805]
- scheduling.alpha.latency_p95 (1) -0.040144 [-0.040144, -0.040144]
- scheduling.beta.latency_p95 (1) -0.52351 [-0.52351, -0.52351]
- scheduling.idle_slot_s (1) +0.4997 [+0.4997, +0.4997]
- scheduling.throughput (1) -9.5393 [-9.5393, -9.5393]
- tenant.alpha.latency_p95 (1) +1.0605 [+1.0605, +1.0605]
- tenant.beta.latency_p95 (1) -0.63731 [-0.63731, -0.63731]
- tenant.idle_slot_s (1) +9.5738 [+9.5738, +9.5738]
- tenant.throughput (1) -40.397 [-40.397, -40.397]

## Capacity borrowing

Healthy p95s start at release for preloads and at acceptance for returning demand. Gaps count other starts while eligible under hard limits.

| Workload | Trial | Arm | Success/s | Busy worker-s | Idle worker-s | Utilization | Healthy wait p95 s | Healthy completion p95 s | Alpha starts / gap | Beta starts / gap | Healthy gap | Dead | Unfinished |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| returning_sibling | 0 | static2 | 31.658 | 3.785 | 12.422 | 0.23355 | 1.822 | 1.8362 | 64 / 0 | — | 46 | 0 | 0 |
| returning_sibling | 0 | dynamic | 91.623 | 4.2853 | 1.3161 | 0.76505 | 0.13524 | 0.15638 | 64 / 0 | — | 4 | 0 | 0 |
| returning_sibling | 0 | static8 | 88.866 | 4.1815 | 1.5941 | 0.724 | 0.50412 | 0.53393 | 64 / 0 | — | 40 | 0 | 0 |
| returning_tenant | 0 | static2 | 32.076 | 4.091 | 11.904 | 0.25578 | 0.18602 | 0.20273 | 48 / 1 | 16 / 1 | 1 | 0 | 0 |
| returning_tenant | 0 | dynamic | 88.206 | 4.3758 | 1.4525 | 0.75078 | 0.12191 | 0.15001 | 48 / 3 | 16 / 1 | 1 | 0 | 0 |
| returning_tenant | 0 | static8 | 91.054 | 4.5024 | 1.1368 | 0.79841 | 0.19453 | 0.21645 | 48 / 1 | 16 / 1 | 1 | 0 | 0 |
| siblings | 0 | static2 | 30.709 | 3.9022 | 12.81 | 0.2335 | 2.0692 | 2.0841 | 64 / 0 | — | 48 | 0 | 0 |
| siblings | 0 | dynamic | 83.277 | 4.7605 | 1.408 | 0.77174 | 0.45724 | 0.49922 | 64 / 0 | — | 5 | 0 | 0 |
| siblings | 0 | static8 | 100.75 | 4.0324 | 1.0668 | 0.79079 | 0.61484 | 0.63522 | 64 / 0 | — | 48 | 0 | 0 |
| solo | 0 | static2 | 26.358 | 3.4513 | 11.134 | 0.23662 | — | — | 48 / 0 | — | — | 0 | 0 |
| solo | 0 | dynamic | 79.256 | 3.7797 | 1.0812 | 0.77758 | — | — | 48 / 0 | — | — | 0 | 0 |
| solo | 0 | static8 | 76.939 | 3.9866 | 1.0215 | 0.79603 | — | — | 48 / 0 | — | — | 0 | 0 |
| tenants | 0 | static2 | 31.804 | 4.1322 | 12.006 | 0.25606 | 0.3312 | 0.34889 | 48 / 1 | 16 / 1 | 1 | 0 | 0 |
| tenants | 0 | dynamic | 88.274 | 4.4988 | 1.3165 | 0.77361 | 0.2716 | 0.29381 | 48 / 2 | 16 / 1 | 1 | 0 | 0 |
| tenants | 0 | static8 | 96.268 | 4.4087 | 0.92437 | 0.82667 | 0.28636 | 0.30841 | 48 / 1 | 16 / 1 | 1 | 0 | 0 |

### Median paired change with borrowing

| Workload | Reference | Success/s | Idle worker-s | Utilization change | Healthy wait p95 s | Healthy completion p95 s |
|---|---|---:|---:|---:|---:|---:|
| solo | static2 | +52.898 | -10.053 | +0.54096 | — | — |
| solo | static8 | +2.3172 | +0.059648 | -0.01845 | — | — |
| tenants | static2 | +56.47 | -10.689 | +0.51755 | -0.059602 | -0.055079 |
| tenants | static8 | -7.9936 | +0.39216 | -0.053061 | -0.014765 | -0.0146 |
| siblings | static2 | +52.569 | -11.402 | +0.53825 | -1.612 | -1.5849 |
| siblings | static8 | -17.476 | +0.3412 | -0.019047 | -0.15759 | -0.136 |
| returning_tenant | static2 | +56.13 | -10.451 | +0.49501 | -0.064111 | -0.052724 |
| returning_tenant | static8 | -2.8483 | +0.3157 | -0.047625 | -0.072618 | -0.066446 |
| returning_sibling | static2 | +59.965 | -11.105 | +0.5315 | -1.6868 | -1.6798 |
| returning_sibling | static8 | +2.7574 | -0.278 | +0.041048 | -0.36888 | -0.37755 |
