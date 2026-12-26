"""Measure the checked-out fair dispatcher against preloaded, stable queues."""
import os
import time
from collections import Counter, defaultdict
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from threading import Event
from uuid import UUID

from app.dispatcher import Dispatcher, open_scheduler
from app.metrics import emit
from app.settings import load_settings
from experiments.report import one_event, percentile, seconds
from experiments.workload import burst, extend_roster


POLLS = 5


class CountSQL:
    """Count requests on the scheduler session only. Never log credentials or payloads."""
    def __init__(self, conn):
        self.conn = conn
        self.counts = Counter()
        self.first_candidate = None

    def close(self):
        self.conn.close()

    def transaction(self):
        self.counts['transactions'] += 1
        return self.conn.transaction()

    def execute(self, sql, params=None):
        cursor = self.conn.execute(sql, params)
        self.counts['statements'] += 1
        if 'e.raw_payload' in sql and 'LIMIT 1' in sql:
            self.counts['candidates'] += 1
            self.counts['misses'] += int(cursor.rowcount == 0)
            if self.first_candidate is None:
                self.first_candidate = sql, params.copy()
        elif 'SELECT id, claim_count, tenant_id, endpoint_id' in sql:
            self.counts['lease_reads'] += 1
        elif 'SELECT id, tenant_id, state, claim_count, deadline' in sql:
            self.counts['sweeps'] += 1
        return cursor


class MeasuredDispatcher(Dispatcher):
    def __init__(self, conn, *args, **kwargs):
        # A paused lab VM can leave the client between settlement statements.
        # Allow for this before timing either snapshot. Keep query and lock limits.
        conn.execute("SET idle_in_transaction_session_timeout = '20s'")
        super().__init__(CountSQL(conn), *args, **kwargs)

    def claim_next(self, occupied):
        before = self.conn.counts['candidates']
        start = time.monotonic()
        claim = super().claim_next(occupied)
        self.selections.append(dict(elapsed_ms=(time.monotonic()-start)*1000,
                                    candidates=self.conn.counts['candidates']-before,
                                    delivery_id=claim.id if claim else None))
        return claim

    def step(self):
        self.conn.counts.clear()
        self.selections = []
        super().step()
        self.poll = dict(counts=dict(self.conn.counts), selections=self.selections,
                         turn=self.turn, pending=len(self.pending))
        emit('scheduler_poll', **self.poll)


@contextmanager
def roster(size):
    # Only the disposable lab tmpfs. Restore the two-tenant fixture for other cases.
    files = [Path(os.environ['CONFIG_PATH']), Path('.local/tokens.json'), Path('.local/signing.json')]
    original = [path.read_bytes() for path in files]
    try:
        extend_roster(f'tenant{i}' for i in range(2, size))
        yield
    finally:
        for path, content in zip(files, original):
            path.write_bytes(content)


def delayed_polls_and_plans(lab):
    """Replay the first real candidate with the same cursor and two availability distributions."""
    settings = replace(load_settings(lab.env['DATABASE_URL']), scheduling_policy='fair',
                       tenant_concurrency=8, endpoint_concurrency=8, max_claims=20, poll_interval=0.01)
    lab.conn.execute('UPDATE deliveries SET available_at = deadline')
    lab.conn.execute('ANALYZE deliveries; ANALYZE events; ANALYZE endpoints')
    with open_scheduler(settings) as conn:
        dispatcher = MeasuredDispatcher(conn, settings, None, None, Event())
        # Start immediately before the first active UUID. V4 probes that exact
        # tenant. V5 searches the suffix containing both active tenants.
        first = min(UUID(lab.tenants[name]) for name in ('alpha', 'beta'))
        dispatcher.last_tenant = dispatcher.roster[dispatcher.roster.index(first)-1]
        polls = lab.raw['delayed_polls'] = []
        for _ in range(POLLS):
            dispatcher.step()
            polls.append(dispatcher.poll)
            time.sleep(settings.poll_interval)
        sql, params = dispatcher.conn.first_candidate
        lab.raw.update(candidate_sql=sql, candidate_params=params)

        def explain():
            row = conn.execute('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + sql, params).fetchone()
            return row['QUERY PLAN'][0]

        lab.raw['delayed_plan'] = explain()
        lab.conn.execute('''UPDATE deliveries d SET available_at = e.accepted_at
                            FROM events e WHERE e.id = d.event_id''')
        lab.conn.execute('ANALYZE deliveries')
        lab.raw['sparse_plan'] = explain()


def workload(lab, case, size, count):
    names = list(lab.tenants) if case == 'dense' else ['alpha', 'beta']
    lab.raw.update(group='active_tenants', case=case, registered=size, active=names, planned=count)
    for name in names:
        lab.fault(lab.create_endpoint(name), slow_headers=0.005)
        burst(lab, name, count // len(names))
    if case == 'sparse':
        delayed_polls_and_plans(lab)
    lab.raw['initial'] = lab.backlog()
    lab.raw['ready'] = lab.conn.execute("""
        SELECT id, tenant_id, available_at FROM deliveries WHERE state='ready'
        AND available_at <= clock_timestamp() AND deadline > clock_timestamp()
        ORDER BY available_at, id
    """).fetchall()
    if len(lab.raw['ready']) != count:
        raise AssertionError(f"{lab.name} expected {count} ready deliveries, found {len(lab.raw['ready'])}")
    lab.dispatch()

    def idle_interval_complete():
        if lab.conn.execute('SELECT outstanding FROM admission_guard').fetchone()['outstanding']:
            return False
        polls = [r for r in lab.events() if r['event'] == 'scheduler_poll']
        if polls and polls[-1]['turn'] > count:
            raise AssertionError(f'{lab.name} had extra claims in a stable workload')
        # The first such step includes the last settlement. Take five more full polls.
        return sum(p['turn'] == count and not p['pending'] for p in polls) >= POLLS + 1

    lab.until(idle_interval_complete, 180)
    lab.raw['final'] = lab.backlog()
    return lab.drain()['active_tenants']


def plan_metrics(plan):
    nodes = [plan['Plan']]
    filtered, sorts, sort_cost = 0, 0, 0
    while nodes:
        node = nodes.pop()
        filtered += node.get('Rows Removed by Filter', 0) * node['Actual Loops']
        if node['Node Type'] in ('Sort', 'Incremental Sort'):
            sorts += 1
            sort_cost += node['Total Cost']
        nodes.extend(node.get('Plans', []))
    return dict(filtered_rows_count=filtered, sort_nodes_count=sorts, sort_subtrees_planner_cost=sort_cost,
                shared_hits_blocks=plan['Plan']['Shared Hit Blocks'],
                shared_reads_blocks=plan['Plan']['Shared Read Blocks'],
                planning_ms=plan['Planning Time'], execution_ms=plan['Execution Time'])


def empty_metrics(polls):
    counts = [p['counts'] for p in polls]
    return dict(candidate_selects_per_poll=sum(c['candidates'] for c in counts)/len(polls),
                scheduler_sql_per_poll=sum(c['statements'] for c in counts)/len(polls),
                transactions_per_poll=sum(c['transactions'] for c in counts)/len(polls),
                selection_p95_ms=percentile([s['elapsed_ms'] for p in polls for s in p['selections']]))


def observations(d, measured, side='current'):
    settings = one_event(d['sender'], 'dispatcher_ready')['settings']
    claims = [r for r in d['sender'] if r['event'] == 'claim']
    n = len(claims)
    polls = [r for r in d['sender'] if r['event'] == 'scheduler_poll']
    end = next(i+1 for i, p in enumerate(polls) if p['turn'] == n and not p['pending'])
    busy, idle = polls[:end], polls[end:end+POLLS]
    selections = [s for p in busy for s in p['selections']]
    totals = Counter()
    for p in busy:
        totals.update(p['counts'])

    # With both caps equal to W, every remaining preloaded tenant fits at
    # every free slot. Draining one oldest per UUID per round is the V4 order.
    queues = defaultdict(list)
    for r in d['ready']:
        queues[r['tenant_id']].append(r['id'])
    expected = [queues[t][i] for i in range(max(map(len, queues.values())))
                for t in sorted(queues) if i < len(queues[t])]
    last, gaps = {}, []
    for i, claim in enumerate(claims):
        tenant = claim['tenant_id']
        gaps.append(i - last.get(tenant, -1) - 1)
        last[tenant] = i

    empty = idle + d.get('delayed_polls', [])
    checks = dict(
        fair=settings['scheduling_policy'] == 'fair' and not settings['circuit_breaker_enabled']
             and settings['tenant_concurrency'] == settings['endpoint_concurrency'] == settings['workers'] == 8
             and settings['tenant_soft_concurrency'] is None and settings['endpoint_soft_concurrency'] is None,
        roster=len(d['initial']) == len(d['quotas']) == d['registered']
               and {r['name'] for r in d['initial'] if r['actual']} == set(d['active']),
        counters=all(r['tenant_count'] == r['actual'] and r['global_count'] == total
                     for key, total in [('initial', n), ('final', 0)] for r in d[key]),
        stable_order=[r['delivery_id'] for r in claims] == expected
                     == [s['delivery_id'] for s in selections if s['delivery_id']],
        no_missed_work=all(s['delivery_id'] for s in selections[:n]),
        progress=len(queues) == len(last) == len(d['active']) and max(gaps) < len(queues),
        drained=measured['success'] == measured['claims'] == measured['effects'] == len(expected) == n == d['planned']
                and measured['dead'] == measured['censored'] == 0,
        # Each successful delivery adds two claim writes and five statements
        # for terminal settlement including both counter releases.
        counted=totals['candidates'] == sum(s['candidates'] for s in selections) == totals['misses'] + n
                and totals['sweeps'] == totals['lease_reads'] == len(busy)
                and totals['statements'] == totals['candidates'] + 2*len(busy) + 7*n,
        empty_polls=len(idle) == POLLS and all(
            len(p['selections']) == 1 and not p['selections'][0]['delivery_id']
            and p['counts']['misses'] == p['counts']['candidates'] == p['counts']['statements']-2
            and p['counts']['sweeps'] == p['counts']['lease_reads'] == 1 for p in empty),
    )
    waits = {a['delivery_id']: seconds(a['claimed_at'], d['release']) for a in d['attempts']}
    timings = [waits[r['delivery_id']] for r in claims]
    metrics = dict(candidate_selects_per_claim=totals['candidates']/n, candidate_misses_per_claim=totals['misses']/n,
                   scheduler_sql_per_claim=totals['statements']/n, transactions_per_claim=totals['transactions']/n,
                   lease_reads_per_claim=totals['lease_reads']/n, sweeps_per_claim=totals['sweeps']/n,
                   selection_p95_ms=percentile([s['elapsed_ms'] for s in selections]),
                   first_claim_wait_s=timings[0], claim_wait_p95_s=percentile(timings),
                   slowest_tenant_first_claim_wait_s=max(waits[q[0]] for q in queues.values()),
                   successes_per_s=measured['throughput'], max_gap_turns=max(gaps))
    metrics.update({'idle_'+k: v for k, v in empty_metrics(idle).items()})
    if d['case'] == 'sparse':
        checks['plans'] = (len(d['delayed_polls']) == POLLS and d['delayed_plan']['Plan']['Actual Rows'] == 0
                           and d['sparse_plan']['Plan']['Actual Rows'] == 1)
        metrics.update({'delayed_'+k: v for k, v in empty_metrics(d['delayed_polls']).items()})
        metrics.update({'plan_'+k: v for k, v in plan_metrics(d['sparse_plan']).items()})
        metrics.update({'delayed_plan_'+k: v for k, v in plan_metrics(d['delayed_plan']).items()})
    if side == 'current':
        checks['one_pass_bound'] = selections[0]['candidates'] == 1 and all(
            1 <= s['candidates'] <= 2 for p in busy + empty for s in p['selections'])
    # Stable publication keys let the launcher compare turns across random delivery UUIDs.
    keys = {o['receipt']['deliveries'][0]['delivery_id']: o['key'] for o in d['offers']}
    return dict(checks=checks, metrics=metrics, claim_order=[keys[r['delivery_id']] for r in claims])


def run(args, lab_type):
    indices = range(args.trials)
    index = os.getenv('WEBHOOK_TRIAL_INDEX')
    if args.mode == 'benchmark' and index is not None:
        if index not in ('0', '1', '2'):
            raise ValueError('Expected benchmark trial index 0, 1 or 2')
        args.seed = 20261202
        indices = [int(index)]
    for trial in indices:
        for size in (2, 16, 64, 128):
            with roster(size):
                cases = ['sparse', 'dense'] if size == 128 else [f'sparse{size}']
                for case in cases:
                    count = 64 if args.mode == 'quick' and case != 'dense' else 256
                    with lab_type(args, f'active-{trial}-{case}', trial, scheduling_policy='fair', lease_seconds=30,
                                  experiment_active_tenants=True) as lab:
                        workload(lab, case, size, count)
