"""Run the same HTTP workload against one actual sender snapshot per invocation."""
import os
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, wait
from threading import Barrier

from experiments.report import measure, percentile, save_trial
from experiments.workload import extend_roster, publish


def probe(lab):
    """Observe the wait chain or Beta's durable commit before unlocking Alpha."""
    import psycopg

    alpha, beta = lab.raw['offers']
    with ThreadPoolExecutor(2) as threads:
        with psycopg.connect(lab.env['DATABASE_URL'], connect_timeout=3) as holder:
            holder.execute("SELECT id FROM tenants WHERE name='alpha' FOR UPDATE")
            first = threads.submit(publish, lab, alpha)

            def blocked_by(pid):
                return lab.conn.execute("""
                    SELECT pid FROM pg_stat_activity WHERE datname = current_database()
                    AND usename = 'sender_runtime' AND %s = ANY(pg_blocking_pids(pid))
                """, (pid,)).fetchone()

            pid = holder.info.backend_pid
            lab.until(lambda: blocked_by(pid), 2)
            waiter = blocked_by(pid)['pid']
            second = threads.submit(publish, lab, beta)
            lab.until(lambda: second.done() or blocked_by(waiter), 2)
            committed = lab.conn.execute("""
                SELECT EXISTS (SELECT FROM events e JOIN tenants t ON t.id = e.tenant_id
                               WHERE t.name='beta' AND e.idempotency_key = %s) AS visible
            """, (beta['key'],)).fetchone()['visible']
            lab.raw.update(holder=pid, alpha_waiter=waiter, beta_waiter=blocked_by(waiter),
                           beta_visible=committed, alpha_blocked=blocked_by(pid) == {'pid': waiter})
        first.result(timeout=5)
        second.result(timeout=5)


def timed(lab, mixed):
    raw = lab.raw
    items = raw['offers']
    for item in items[:raw['preload']]:
        publish(lab, item)
    raw['initial'] = lab.backlog()
    if mixed:
        lab.dispatch()
        lab.until(lambda: any(r['event'] == 'claim' for r in lab.events()), 10)

    # One closed-loop stream per thread. With four independent tenants each
    # concurrent publisher owns one tenant. The serial run replays the same plan.
    workers = raw['publishers']
    start = Barrier(workers + 1, timeout=5)

    def stream(lane):
        start.wait()
        for item in items[raw['preload'] + lane::workers]:
            publish(lab, item)

    samples = raw['lock_samples'] = []
    with ThreadPoolExecutor(workers) as threads:
        futures = [threads.submit(stream, lane) for lane in range(workers)]
        start.wait()
        while True:
            sample = lab.conn.execute("""
                SELECT count(*) FILTER (WHERE application_name <> 'webhook-dispatcher') AS api,
                       count(*) FILTER (WHERE application_name = 'webhook-dispatcher') AS scheduler
                FROM pg_stat_activity WHERE datname = current_database()
                  AND usename = 'sender_runtime' AND wait_event_type = 'Lock'
            """).fetchone()
            samples.append(dict(at=time.monotonic(), **sample))
            if not wait(futures, timeout=0.005).not_done:
                break
        for future in futures:
            future.result()
    if mixed:
        raw['after_publish'] = lab.backlog()
        return lab.drain()
    return save_trial(lab)


def measure_admission(d):
    offers = d['offers']
    accepted = {o['receipt']['event_id']: o for o in offers if o['status'] == 202}
    rows = d['deliveries']
    mixed = d['case'] == 'mixed'
    checks = {
        'commits': len(accepted) == len(d['events']) == len(offers) and all(
            (e['tenant'], e['key'], e['digest'], e['bytes']) ==
            (accepted[e['id']]['tenant'], accepted[e['id']]['key'], accepted[e['id']]['digest'], 256)
            for e in d['events']),
        'fanout': len(rows) == len(accepted) and all(
            accepted[r['event_id']]['receipt']['deliveries'] ==
            [{'delivery_id': r['id'], 'endpoint_id': r['endpoint_id']}]
            and d['endpoints'][r['endpoint_id']] == accepted[r['event_id']]['tenant'] + '.experiment'
            for r in rows),
        'pool': d['pool_size'] == 4,
    }
    if not mixed:
        checks['dispatch_off'] = not d['sender'] and not d['attempts'] and all(r['state'] == 'ready' for r in rows)
    counters = any(r['tenant_count'] is not None or r['global_count'] is not None for r in d['final'])
    for key in ('initial', 'after_publish', 'final'):
        if key not in d:
            continue
        snapshot = d[key]
        total = sum(r['actual'] for r in snapshot)
        checks[key + '_caps'] = (len(snapshot) == len(d['quotas']) and total <= d['global_cap']
                                 and all(r['actual'] <= r['backlog_cap'] for r in snapshot))
        if counters:
            checks[key + '_counters'] = all(r['actual'] == r['tenant_count'] and r['global_count'] == total
                                           for r in snapshot)
        if key == 'initial':
            expected = Counter(o['tenant'] for o in offers[:d['preload']])
            checks['preload'] = total == d['preload'] and all(r['actual'] == expected[r['name']] for r in snapshot)
        if key == 'final':
            checks['backlog'] = total == (0 if mixed else len(accepted))

    if d['case'] == 'probe':
        checks['alpha_waited'] = d['alpha_blocked']
        if counters:
            checks['independent_progress'] = d['beta_visible'] and not d['beta_waiter']
        else:
            checks['guard_convoy'] = bool(d['beta_waiter']) and not d['beta_visible']
        metrics = dict(beta_committed_while_blocked_count=int(d['beta_visible']),
                       beta_waiting_behind_alpha_count=int(bool(d['beta_waiter'])))
        return dict(checks=checks, metrics=metrics)

    batch = offers[d['preload']:]
    start, end = min(o['sent'] for o in batch), max(o['ended'] for o in batch)
    latency = [1000 * (o['ended'] - o['sent']) for o in batch]
    rejected = Counter(o['reason'] for o in batch if o['status'] != 202)
    samples = [s for s in d['lock_samples'] if start <= s['at'] <= end]
    checks['sampled'] = len(samples) > 0
    stored = {(e['tenant'], e['key']) for e in d['events']}
    committed = sum((o['tenant'], o['key']) in stored for o in batch)
    metrics = dict(window_s=end-start, committed_events_per_s=committed / (end-start), committed_count=committed,
                   response_p50_ms=percentile(latency, 0.50), response_p95_ms=percentile(latency),
                   rejected_count=rejected.total(), lock_samples_count=len(samples))
    reasons = {'global_backlog', 'tenant_backlog', 'tenant_rate', 'database_unavailable', 'server_saturated'}
    for reason in sorted(set(rejected) | reasons):
        metrics[f'rejected_{reason}_count'] = rejected[reason]
    for name in ('api', 'scheduler'):
        metrics[name + '_lock_wait_observations_count'] = sum(s[name] for s in samples)
        metrics[name + '_lock_wait_peak_count'] = max((s[name] for s in samples), default=0)
        if samples:
            metrics[name + '_lock_wait_samples_ratio'] = sum(s[name] > 0 for s in samples) / len(samples)
    if mixed:
        # Keep the normal attempt, worker, HTTP and receiver reconciliation.
        result = measure(d)
        settled = sum(r['event'] == 'settlement' and start <= r['monotonic_s'] <= end for r in d['sender'])
        checks['overlap'] = settled > 0
        checks['drained_once'] = result['success'] == result['claims'] == result['effects'] == len(rows)
        metrics.update(settlements_during_publish_count=settled, settlements_during_publish_per_s=settled / (end-start),
                       drained_deliveries_per_s=result['throughput'])
    return dict(checks=checks, metrics=metrics)


def run(args, lab_type):
    from app.settings import load_settings

    extend_roster(('gamma', 'delta'))
    indices = range(args.trials)
    index = os.getenv('WEBHOOK_TRIAL_INDEX')
    if args.mode == 'benchmark' and index is not None:
        if index not in ('0', '1', '2'):
            raise ValueError('Expected benchmark trial index 0, 1 or 2')
        args.seed = 20261202
        indices = [int(index)]
    preload, count = (48, 64) if args.mode == 'quick' else (320, 480)
    cases = [('probe', 2), ('hot_serial', 1), ('hot_concurrent', 4),
             ('independent_serial', 1), ('independent_concurrent', 4), ('mixed', 4)]
    for trial in indices:
        for case, workers in cases:
            with lab_type(args, f'admission-{trial}-{case}', trial) as lab:
                names = ['alpha'] if case.startswith('hot') else list(lab.tenants)
                for name in names:
                    lab.create_endpoint(name)
                size = 2 if case == 'probe' else preload + count
                lab.raw.update(group='admission', case=case, publishers=workers, global_cap=int(lab.env['GLOBAL_CAP']),
                               pool_size=load_settings(lab.env['DATABASE_URL']).pool_size,
                               preload=0 if case == 'probe' else preload)
                lab.raw['offers'] = [dict(n=i, tenant=names[i % len(names)], kind='experiment', key=f'event-{i}')
                                     for i in range(size)]
                if case == 'probe':
                    probe(lab)
                    save_trial(lab)
                else:
                    timed(lab, case == 'mixed')
