"""Three matched fair-policy arms, all measured from the lab's saved observations."""
from collections import Counter, defaultdict
from statistics import median

from experiments.report import attempt, inputs, one_event


CASES = ('solo', 'tenants', 'siblings', 'returning_tenant', 'returning_sibling')
POLICIES = {
    'static2': dict(tenant_concurrency=2, endpoint_concurrency=2),
    'dynamic': dict(tenant_concurrency=8, endpoint_concurrency=8,
                    tenant_soft_concurrency=2, endpoint_soft_concurrency=2),
    'static8': dict(tenant_concurrency=8, endpoint_concurrency=8),
}
PAIRED_METRICS = ('successes_per_s', 'idle_worker_s', 'utilization_ratio',
                  'healthy_wait_p95_s', 'healthy_completion_p95_s')


def turns(d, settings):
    """Count other starts while a visible, unstarted job fits both hard caps."""
    # These runs have one destination, one attempt per event and no circuits.
    # A 202 by the preceding scheduler marker proves visibility for this turn.
    # This conservatively omits arrivals racing the current selection.
    waiting = {}
    for offer in d['offers']:
        job, = offer['receipt']['deliveries']
        waiting[job['delivery_id']] = offer['ended'], offer['tenant'], d['endpoints'][job['endpoint_id']]
    previous = d['start_mono']
    active, gap, longest = Counter(), Counter(), Counter()
    starts, order = [], []
    for r in d['sender']:
        if r['event'] != 'futures':
            continue
        endpoint = d['endpoints'][r['endpoint_id']]
        tenant = endpoint.split('.')[0]
        if r['action'] == 'add':
            eligible = set()
            for ended, owner, name in waiting.values():
                if (ended <= previous and active[owner] < settings['tenant_concurrency']
                        and active[name] < settings['endpoint_concurrency']):
                    eligible.update((owner, name))
            gap = Counter({label: gap[label]+1 for label in eligible - {tenant, endpoint}})
            longest |= gap
            _, owner, name = waiting.pop(r['delivery_id'])
            assert (owner, name) == (tenant, endpoint)
            starts.append(attempt(r))
            order.append(endpoint)
            active.update((tenant, endpoint))
        else:
            active.subtract((tenant, endpoint))
        previous = r['monotonic_s']
    assert not waiting and starts == [attempt(r) for r in d['sender'] if r['event'] == 'claim']
    return order, longest


def observations(d, m):
    case, arm = d['case'], d['arm']
    settings = one_event(d['sender'], 'dispatcher_ready')['settings']
    hard = 2 if arm == 'static2' else 8
    soft = 2 if arm == 'dynamic' else None
    expected = dict(workers=8, scheduling_policy='fair', circuit_breaker_enabled=False,
                    tenant_concurrency=hard, endpoint_concurrency=hard,
                    tenant_soft_concurrency=soft, endpoint_soft_concurrency=soft)
    labels = list(d['endpoints'].values())
    tenants = sorted({name.split('.')[0] for name in labels})
    busy = sum(m[name+'.slot_s'] for name in labels)
    order, longest = turns(d, settings)
    metrics = dict(successes_per_s=m['throughput'], busy_worker_s=busy, idle_worker_s=m['idle_slot_s'],
                   utilization_ratio=busy/(settings['workers'] * m['slot_window_s']),
                   peak_workers_count=m['peak_workers'], slow_peak_count=m['alpha.slow.peak'],
                   successes_count=m['success'], dead_count=m['dead'], unfinished_count=m['censored'])
    for tenant in tenants:
        metrics[tenant+'_starts_count'] = sum(name.startswith(tenant+'.') for name in order)
        metrics[tenant+'_max_bypass_turns'] = longest[tenant]
    # Static fair selection already gives every eligible tenant a turn per ring.
    max_gap = len(d['quotas']) - 1
    if arm == 'dynamic':
        max_gap += settings['workers']
    checks = {
        'settings': all(settings[k] == v for k, v in expected.items()),
        'hard_limits': m['peak_workers'] <= 8 and all(m[name+'.peak'] <= hard for name in tenants + labels),
        'finished': m['planned'] == m['success'] == m['claims'] == m['starts'] == m['ends']
                    and m['dead'] == m['censored'] == 0,
        'tenant_progress': max(longest[t] for t in tenants) <= max_gap,
    }
    if case == 'solo':
        checks['filled_to_hard_limit'] = m['alpha.slow.peak'] == hard
        if arm == 'dynamic':
            checks['borrowed'] = m['alpha.slow.peak'] > settings['endpoint_soft_concurrency']
    else:
        live = case.startswith('returning')
        healthy = 'alpha.fast' if 'sibling' in case else 'beta.fast'
        wait, completion = ('wait_p95', 'latency_p95') if live else ('release_wait_p95', 'completion_p95')
        metrics.update(healthy_wait_p95_s=m[healthy+'.'+wait], healthy_completion_p95_s=m[healthy+'.'+completion],
                       healthy_max_bypass_turns=longest[healthy])
        fast = [o for o in d['offers'] if o['kind'] == 'fast']
        if live:
            first = fast[0]['sent']
            checks['returned_after_fill'] = any(r['event'] == 'futures' and r['outstanding'] == hard
                                                and r['monotonic_s'] < first for r in d['sender'])
        else:
            checks['preloaded'] = fast[-1]['ended'] < d['start_mono']
        if arm == 'dynamic':
            checks['healthy_during_slow_backlog'] = 'alpha.slow' in order[order.index(healthy)+1:]
        elif 'sibling' in case:
            # Both static arms share the tenant and endpoint ceiling. When
            # there is a tenant slot, the older slow backlog is eligible.
            checks['oldest_first'] = 'alpha.slow' not in order[order.index(healthy)+1:]
    return dict(inputs=inputs(d), metrics=metrics, checks=checks)


def trial_row(case, trial, arm, values):
    cells = [case, str(trial), arm]
    for key in ('successes_per_s', 'busy_worker_s', 'idle_worker_s', 'utilization_ratio',
                'healthy_wait_p95_s', 'healthy_completion_p95_s'):
        cells.append(f'{values[key]:.5g}' if key in values else '—')
    for tenant in ('alpha', 'beta'):
        starts = values.get(tenant+'_starts_count')
        gap = values.get(tenant+'_max_bypass_turns')
        cells.append(f'{starts} / {gap}' if starts is not None else '—')
    cells.extend(str(values.get(k, '—')) for k in ('healthy_max_bypass_turns', 'dead_count', 'unfinished_count'))
    return '| ' + ' | '.join(cells) + ' |'


def summarize(groups, minimum, side):
    trials = sorted({trial for _, trial in groups})
    checks = {'complete_trials': len(trials) >= minimum and trials == list(range(len(trials)))
              and set(groups) == {(case, trial) for trial in trials for case in CASES}}
    samples = defaultdict(list)
    lines = ['', '## Capacity borrowing', '',
             'Healthy p95s start at release for preloads and at acceptance for returning demand. '
             'Gaps count other starts while eligible under hard limits.', '',
             '| Workload | Trial | Arm | Success/s | Busy worker-s | Idle worker-s | Utilization | '
             'Healthy wait p95 s | Healthy completion p95 s | Alpha starts / gap | Beta starts / gap | '
             'Healthy gap | Dead | Unfinished |',
             '|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|']
    for (case, trial), arms in sorted(groups.items()):
        order = list(reversed(POLICIES)) if trial % 2 else list(POLICIES)
        prefix = f'{case}_{trial}_'
        plan = arms['dynamic']['inputs']
        checks[prefix+'matched'] = (set(arms) == set(order) and plan['order'] == order
                                    and all(result['inputs'] == plan for result in arms.values()))
        for arm in order:
            values = arms[arm]['metrics']
            lines.append(trial_row(case, trial, arm, values))
            checks.update({prefix+arm+'_'+k: passed for k, passed in arms[arm]['checks'].items()})
            for key, value in values.items():
                samples[f'{case}_{arm}_{key}'].append(value)
            if arm != 'dynamic':
                for key in PAIRED_METRICS:
                    if key in values:
                        difference = arms['dynamic']['metrics'][key] - values[key]
                        samples[f'{case}_dynamic_minus_{arm}_{key}'].append(difference)

    metrics = {key: median(values) for key, values in samples.items()}
    lines.extend(['', '### Median paired change with borrowing', '',
                  '| Workload | Reference | Success/s | Idle worker-s | Utilization change | Healthy wait p95 s | '
                  'Healthy completion p95 s |', '|---|---|---:|---:|---:|---:|---:|'])
    for case in CASES:
        for reference in ('static2', 'static8'):
            cells = [case, reference]
            for name in PAIRED_METRICS:
                key = f'{case}_dynamic_minus_{reference}_{name}'
                cells.append(f'{metrics[key]:+.5g}' if key in metrics else '—')
            lines.append('| ' + ' | '.join(cells) + ' |')
    evidence = dict(group='borrowing', side=side, trials=len(trials),
                    checks=checks, metrics=metrics)
    failed = [name for name, passed in checks.items() if not passed]
    if failed:
        raise AssertionError(f'Borrowing checks failed {failed}')
    return lines, evidence
