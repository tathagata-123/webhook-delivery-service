"""Finite evaluations in a new local Compose project."""
import argparse
import hashlib
import json
import os
import platform
import signal
import subprocess
import sys
import time
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = Path('/results')


def command(argv, timeout=120, **options):
    return subprocess.run(argv, check=True, timeout=timeout, cwd=ROOT, **options)


def source_identity():
    """Always identify the executable inputs, including an uncommitted or ZIP source tree."""
    paths = [ROOT/name for name in ('.dockerignore', 'Dockerfile', 'requirements.txt', 'pytest.ini',
                                   'compose.yaml', 'experiments/compose.yaml')]
    for folder in ('app', 'receiver', 'scripts', 'tests', 'experiments'):
        paths.extend((ROOT/folder).glob('*.py'))
    paths.extend((ROOT/'sql').glob('*.sql'))
    files = {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(paths)}
    digest = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
    result = dict(source_sha256=digest, source_files=files, git_commit=None, dirty=None)
    if (ROOT/'.git').exists():
        try:
            commit = command(['git', 'rev-parse', 'HEAD'], capture_output=True, text=True).stdout.strip()
            status = command(['git', 'status', '--porcelain'], capture_output=True, text=True).stdout
            result.update(git_commit=commit, dirty=bool(status))
        except (OSError, subprocess.SubprocessError):
            pass  # Optional metadata. The fingerprint above also works without Git.
    return result


def host(args):
    def capture(*cmd):
        return command(cmd, capture_output=True, text=True).stdout.strip()

    project = 'webhook-exp-' + uuid4().hex
    output = args.output or ROOT / 'experiments/results' / ('run-' + project)
    metadata = dict(project=project, **source_identity(), os=platform.platform(),
                    side=os.getenv('WEBHOOK_SIDE', 'current'), trial_index=os.getenv('WEBHOOK_TRIAL_INDEX'),
                    cpu=platform.processor(), logical_cpus=os.cpu_count(), options=vars(args),
                    limits={'lab': '4 CPUs / 2 GiB', 'postgres': '2 CPUs / 1 GiB'}, started=time.time())
    if sys.platform == 'darwin':
        metadata.update(cpu=capture('sysctl', '-n', 'machdep.cpu.brand_string'),
                        memory_bytes=int(capture('sysctl', '-n', 'hw.memsize')))
    else:
        metadata['memory_bytes'] = os.sysconf('SC_PAGE_SIZE') * os.sysconf('SC_PHYS_PAGES')
    output.mkdir(mode=0o700, parents=True)
    (output/'host.json').write_text(json.dumps(metadata, default=str, indent=2))
    env = dict(HOME=os.environ['HOME'], PATH=os.environ['PATH'], COMPOSE_DISABLE_ENV_FILE='1',
               LAB_OUTPUT=str(output.resolve()), LAB_PASSWORD=uuid4().hex,
               WEBHOOK_SIDE=os.getenv('WEBHOOK_SIDE', 'current'))
    trial_env = []
    if 'WEBHOOK_TRIAL_INDEX' in os.environ:
        env['WEBHOOK_TRIAL_INDEX'] = os.environ['WEBHOOK_TRIAL_INDEX']
        trial_env = ['-e', 'WEBHOOK_TRIAL_INDEX']
    dc = ['docker', 'compose', '-p', project, '-f', str(ROOT/'experiments/compose.yaml')]
    print(project, output, flush=True)
    command(dc + ['build', 'lab'], env=env, timeout=300)
    try:
        command(dc + ['up', '-d', '--wait', 'db'], env=env)
        command(dc + ['run', '--rm', '-T', '--use-aliases', '-e', 'WEBHOOK_SIDE', *trial_env,
                      'lab', 'python', '-m', 'experiments.run',
                      '--inside', *sys.argv[1:]], env=env, timeout=args.timeout + 60)
    finally:
        command(dc + ['down', '-v', '--timeout', '15'], env=env)
        command(['docker', 'image', 'rm', 'webhook-lab:' + project], env=env)


class Lab:
    def __init__(self, args, name, trial=0, **settings):
        import httpx
        import psycopg
        from psycopg.rows import dict_row
        from scripts.isolated import disposable_databases

        self.name, self.seed = name, args.seed + trial
        self.stack, self.processes = ExitStack(), {}
        self.raw = dict(name=name, mode=args.mode, seed=self.seed, trial=trial, offers=[], samples=[], endpoints={})
        self.directory = Path(self.stack.enter_context(TemporaryDirectory()))
        self.release = self.directory/'release'
        self.tokens = json.loads(Path('.local/tokens.json').read_text())
        self.tenants = {t['name']: t['id'] for t in json.loads(Path(os.environ['CONFIG_PATH']).read_text())['tenants']}
        defaults = dict(workers=8, tenant_concurrency=8, endpoint_concurrency=8, global_cap=100000,
                        scheduling_policy='fifo', circuit_breaker_enabled=False,
                        delivery_lifetime=300, max_claims=20, lease_seconds=15, retry_base=0.1, retry_cap=1, poll_interval=0.01,
                        circuit_breaker_failure_threshold=4, circuit_breaker_cooldown_seconds=1)
        self.env = {k.upper(): str(v).lower() for k, v in (defaults | settings).items()}
        self.env.update(PATH=os.environ['PATH'], LOCAL_DEMO='1', CONFIG_PATH=os.environ['CONFIG_PATH'],
                        EXPERIMENT_SEED=str(self.seed), EXPERIMENT_RELEASE=str(self.release), PYTHONDONTWRITEBYTECODE='1')
        try:
            db = self.stack.enter_context(disposable_databases())
            def observe(url):
                return self.stack.enter_context(psycopg.connect(url, autocommit=True, row_factory=dict_row,
                    connect_timeout=3, options='-c statement_timeout=5000 -c lock_timeout=2000'))
            self.conn, self.rc = observe(db.sender), observe(db.receiver)
            self.raw.update(sender_db=self.conn.info.dbname, receiver_db=self.rc.info.dbname)
            self.env['DATABASE_URL'] = db.sender_runtime
            self.client = self.stack.enter_context(httpx.Client(base_url='http://127.0.0.1:8000', trust_env=False))
            receiver = dict(self.env, RECEIVER_DATABASE_URL=db.receiver_runtime, RECEIVER_FAULTS='1', SIGNING_PATH='.local/signing.json')
            del receiver['DATABASE_URL']
            for name, module, port, env in [('api', 'app.api', 8000, self.env), ('receiver', 'receiver.app', 9000, receiver)]:
                self.start(name, env, 'uvicorn', module+':create_app', '--factory', '--host', '0.0.0.0',
                           '--port', str(port), '--no-access-log', '--log-level', 'error')
            def healthy():
                try:
                    return self.client.get('/readyz').is_success and self.client.get('http://127.0.0.1:9000/healthz').is_success
                except httpx.TransportError:
                    return False
            self.until(healthy, 15)
        except BaseException:
            self.__exit__(*sys.exc_info())
            raise

    def now(self):
        return self.conn.execute('SELECT clock_timestamp() AS t').fetchone()['t']

    def start(self, name, env, *argv):
        with (self.directory/name).open('ab') as log:
            self.processes[name] = subprocess.Popen(argv, env=env, stdout=log, stderr=log)
        self.stack.callback(self.stop, name)

    def stop(self, name, kill=False):
        process = self.processes.pop(name, None)
        if process is None:
            return
        process.send_signal(signal.SIGKILL if kill else signal.SIGTERM)
        try:
            code = process.wait(timeout=12)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
            raise
        expected = -signal.SIGKILL if kill else 0
        if code != expected and not (name != 'dispatcher' and code == -signal.SIGTERM):
            if name == 'dispatcher':
                for row in reversed(self.events(name)):
                    if row['event'] in ('dispatcher_session_error', 'dispatcher_sql_error'):
                        cause = f"{row['exception']} (SQLSTATE {row['sqlstate']})"
                        raise RuntimeError(f'{name} exited {code} with {cause}')
            raise RuntimeError(f'{name} exited {code}')
        return code

    def events(self, name='dispatcher'):
        path = self.directory/name
        if not path.exists():
            return []
        # Only parse complete records while the process is still writing.
        return [json.loads(line) for line in path.read_text().split('\n')[:-1] if line.startswith('{')]

    def start_dispatcher(self, name):
        self.start(name, dict(self.env, SIGNING_PATH='.local/signing.json'), sys.executable, '-m', 'experiments.workload')

    def dispatch(self, outage=None, *, name='dispatcher'):
        ready = sum(r['event'] == 'dispatcher_ready' for r in self.events(name))
        self.release.unlink(missing_ok=True)
        self.start_dispatcher(name)
        self.until(lambda: sum(r['event'] == 'dispatcher_ready' for r in self.events(name)) > ready, 15)
        self.raw.setdefault('start_mono', time.monotonic())
        if outage:
            window = self.fault(**outage)
            self.raw.update(window, release=window['outage_start'])
        else:
            self.raw['restart' if 'release' in self.raw else 'release'] = self.now()
        self.release.touch()

    def until(self, condition, timeout, tick=None, *, expected_exit=None):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            for name, process in self.processes.items():
                code = process.poll()
                if code is not None and (name, code) != expected_exit:
                    raise RuntimeError(name + ' stopped unexpectedly')
            if condition():
                return
            if tick:
                tick()
            time.sleep(0.03)
        raise TimeoutError(self.name + ' timed out')

    def headers(self, tenant):
        return {'Authorization': 'Bearer '+self.tokens[tenant], 'Content-Type': 'application/json'}

    def create_endpoint(self, tenant='alpha', kind='experiment'):
        url = f'http://receiver:9000/hooks/{self.tenants[tenant]}/{kind}'
        response = self.client.post('/v1/endpoints', headers=self.headers(tenant), json={'url': url, 'event_types': [kind]})
        response.raise_for_status()
        endpoint = response.json()['endpoint_id']
        self.raw['endpoints'][endpoint] = tenant + '.' + kind
        return endpoint

    def fault(self, endpoint, **options):
        from scripts.isolated import configure_fault
        return configure_fault(self.rc, endpoint, **options)

    def await_committed_reply(self):
        """The only delivery is still leased, with the reply gated after the effect."""
        self.until(lambda: self.rc.execute('SELECT gate_entered FROM faults').fetchone()['gate_entered'], 10)
        before = self.conn.execute("""SELECT d.id, d.endpoint_id, d.state, a.*, clock_timestamp() AS observed
            FROM deliveries d JOIN attempts a ON d.id=a.delivery_id""").fetchone()
        inbox = self.rc.execute('SELECT * FROM inbox JOIN business USING(endpoint_id)').fetchone()
        self.raw.update(before_kill=before, committed=inbox)
        if not (inbox['endpoint_id'] == before['endpoint_id'] and inbox['delivery_id'] == before['id']
                and inbox['effects'] == 1 and before['state'] == 'leased' and before['claim_number'] == 1
                and before['finished_at'] is None and before['lease_until'] > self.now()):
            raise RuntimeError('Missing live post-commit gate')

    def backlog(self):
        # One statement snapshot for the observer. V3 has neither counter field.
        return self.conn.execute("""
            WITH active AS (
                SELECT tenant_id, count(*) AS n, count(*) FILTER (WHERE state = 'leased') AS leased
                FROM deliveries WHERE state IN ('ready', 'leased') GROUP BY tenant_id
            )
            SELECT t.name, t.backlog_cap, coalesce(a.n, 0) AS actual, coalesce(a.leased, 0) AS leased,
                   (to_jsonb(t)->>'outstanding')::bigint AS tenant_count,
                   (to_jsonb(g)->>'outstanding')::bigint AS global_count
            FROM tenants t LEFT JOIN active a ON a.tenant_id = t.id
            CROSS JOIN admission_guard g WHERE g.singleton ORDER BY t.name
        """).fetchall()

    def sample(self):
        at, samples = time.monotonic(), self.raw['samples']
        if samples and at - samples[-1]['at'] < 0.05:
            return
        rows = self.backlog()
        for row in rows:
            row['outstanding'] = row.pop('actual')  # Keep the overload trace's measured count.
        samples.append(dict(at=at, tenants=rows, total=sum(r['outstanding'] for r in rows)))

    def drain(self):
        from experiments.report import save_trial
        def complete():
            row = self.conn.execute('SELECT count(*) AS n, count(terminal_at) AS terminal FROM deliveries').fetchone()
            if row['n'] != row['terminal']:
                return False
            log = self.events()
            terminal = {r['delivery_id'] for r in log if r.get('state') in ('succeeded', 'dead')}
            last = next(r for r in reversed(log) if r['event'] in ('dispatcher_ready', 'futures'))
            return len(terminal) == row['n'] and not last.get('outstanding')
        self.until(complete, 180, self.sample if 'capacity' in self.raw else None)
        self.stop('dispatcher')
        self.raw['stopped'] = self.now()
        return save_trial(self)

    def __enter__(self):
        return self

    def __exit__(self, error_type, error, traceback):
        from experiments.report import save_trial
        try:
            if error_type:
                save_trial(self, failure=error_type.__name__)
        finally:
            self.stack.close()


def check(group, *targets):
    path = OUTPUT/(group+'.txt')
    try:
        with path.open('x') as stream:
            command([sys.executable, '-m', 'pytest', '-v', '-s', '--tb=short', '-p', 'no:cacheprovider', *targets],
                    stdout=stream, stderr=subprocess.STDOUT)
    finally:
        rows = [line for line in path.read_text().splitlines() if line.startswith('{') and '"quota":' in line]
        if rows:
            (OUTPUT/(group+'.jsonl')).write_text('\n'.join(rows)+'\n')


def ingestion(args):
    check('ingestion', 'tests/test_intake.py::test_parallel_duplicate_bodies',
          'tests/test_intake.py::test_fanout_and_debit_rollback', 'tests/test_subscriptions.py::test_ingestion_routing')


def reliability(args):
    from experiments.workload import burst
    for case, settings in [('crash', dict(lease_seconds=2)), ('lost-reply', {}),
                           ('dead-with-effect', dict(lease_seconds=1, max_claims=1))]:
        with Lab(args, case, workers=1, **settings) as lab:
            endpoint = lab.create_endpoint()
            burst(lab, 'alpha', 1)
            lab.fault(endpoint, gate_once=case == 'crash', commit_delay=0 if case == 'crash' else 6)
            lab.dispatch()
            if case == 'crash':
                lab.await_committed_reply()
                before = lab.raw['before_kill']
                lab.raw.update(exit_code=lab.stop('dispatcher', kill=True), exit_mono=time.monotonic(), exited=lab.now())
                lab.fault(endpoint, release=True)
                lab.raw['gate_released'] = lab.now()
                lab.dispatch()
            lab.drain()
            first, *rest = lab.raw['attempts']
            delivery, = lab.raw['deliveries']
            arrival, = lab.raw['arrivals']
            dead = case == 'dead-with-effect'
            assert len(lab.raw['inbox']) == 1 and arrival['requests'] >= (1 if dead else 2)
            assert delivery['state'] == ('dead' if dead else 'succeeded')
            assert (not rest) == dead
            assert first['outcome'] == ('timeout' if case == 'lost-reply' else 'lease_expired')
            if case == 'crash':
                assert first['lease_until'] == before['lease_until'] <= first['finished_at'] <= rest[0]['claimed_at']


def failover(args):
    from experiments.failover import run_case
    for trial in range(args.trials):
        order = ['restart', 'sigkill'] if trial % 2 == 0 else ['sigkill', 'restart']
        order.append('session_loss')
        for case in order:
            workers = 2 if case == 'session_loss' else 1
            with Lab(args, f'failover-{trial}-{case}', trial, workers=workers, lease_seconds=2) as lab:
                lab.raw.update(failover_case=case, order=order)
                run_case(lab)


def arms(args, group, trial, variants, **common):
    order = list(reversed(variants)) if trial % 2 else list(variants)
    for arm in order:
        lab = Lab(args, f'{group}-{trial}-{arm}', trial, **common, **variants[arm])
        lab.raw.update(group=group, arm=arm, order=order, contrast=list(variants))
        yield lab


def preload(args, group, variants):
    from experiments.workload import burst
    outage = group == 'circuits'
    for trial in range(args.trials):
        for lab in arms(args, group, trial, variants):
            with lab:
                beta = 'alpha' if group == 'endpoint' else 'beta'
                slow = lab.create_endpoint('alpha', 'slow')
                lab.fault(lab.create_endpoint(beta, 'fast'), slow_headers=0.005)
                burst(lab, 'alpha', args.noisy, 'slow')
                burst(lab, beta, args.healthy, 'fast')
                if outage:
                    lab.dispatch(dict(endpoint=slow, slow_headers=0.1, outage_seconds=2.5))
                else:
                    lab.fault(slow, slow_headers=0.06)
                    lab.dispatch()
                lab.drain()


def scheduling(args):
    check('scheduling', 'tests/test_scheduling.py')
    preload(args, 'scheduling', {'fifo': {}, 'fair': dict(scheduling_policy='fair')})


def isolation(args):
    check('isolation', 'tests/test_dispatcher.py::test_expired_pending_blocks_active_id_and_counts_against_caps')
    for group in ('tenant', 'endpoint'):
        preload(args, group, {'free': {}, 'capped': {group+'_concurrency': 2}})


def borrowing(args):
    from experiments.borrowing import CASES, POLICIES
    from experiments.workload import burst

    check('borrowing', 'tests/test_borrowing.py')
    for trial in range(args.trials):
        for case in CASES:
            for lab in arms(args, 'borrowing-' + case, trial, POLICIES, scheduling_policy='fair'):
                with lab:
                    lab.raw.update(group='borrowing', case=case)
                    lab.fault(lab.create_endpoint('alpha', 'slow'), slow_headers=0.060)
                    healthy = 'alpha' if 'sibling' in case else 'beta'
                    if case != 'solo':
                        lab.fault(lab.create_endpoint(healthy, 'fast'), slow_headers=0.005)
                    burst(lab, 'alpha', args.noisy, 'slow')
                    live = case.startswith('returning')
                    if live:
                        lab.dispatch()
                        # Wait for observed saturation, including the restrictive
                        # arm where the lone endpoint can occupy only two slots.
                        cap = int(lab.env['TENANT_CONCURRENCY'])
                        lab.until(lambda: any(r['event'] == 'futures' and r['outstanding'] == cap
                                              for r in lab.events()), 10)
                    if case != 'solo':
                        burst(lab, healthy, args.healthy, 'fast')
                    if not live:
                        lab.dispatch()
                    lab.drain()


def circuits(args):
    check('circuits', 'tests/test_dispatcher.py', '-k', 'probe or stale or open_waits')
    preload(args, 'circuits', {'off': {}, 'on': dict(circuit_breaker_enabled=True)})


def overload(args):
    from experiments.workload import burst, offers, publish
    check('overload', 'tests/test_intake.py::test_final_slot_contention')
    for trial in range(args.trials):
        with Lab(args, f'capacity-{trial}', trial, workers=4) as lab:
            lab.fault(lab.create_endpoint(), slow_headers=0.06)
            burst(lab, 'alpha', 64)
            lab.dispatch()
            capacity = lab.drain()['throughput']
        duration = 2 if args.mode == 'quick' else 4
        schedule = []
        for i, factor in enumerate((0.5, 2, 0.5)):
            rate = capacity * factor
            for j in range(int(rate * duration)):
                n = len(schedule)
                schedule.append(dict(n=n, key=f'live-{n}', stage=i, due_s=i*duration + j/rate, kind='experiment',
                                     tenant='alpha' if j % (5 if i == 1 else 2) else 'beta'))
        for lab in arms(args, 'overload', trial, {'free': {}, 'bounded': dict(global_cap=18)}, workers=4):
            with lab:
                if lab.raw['arm'] == 'bounded':
                    lab.conn.execute('UPDATE tenants SET backlog_cap=12')
                for tenant in lab.tenants:
                    lab.fault(lab.create_endpoint(tenant), slow_headers=0.06)
                lab.raw.update(capacity=capacity, stage_s=duration, publishers=8, pending_limit=16)
                offers(lab, schedule)
                lab.drain()

    with Lab(args, 'bucket') as lab:
        lab.create_endpoint()
        lab.conn.execute('UPDATE tenants SET token_rate=1, token_burst=2, token_balance=2, last_refill=clock_timestamp()')
        rows = lab.raw['offers']
        for n in (0, 1, 2, 1, 2):
            if len(rows) == 4:
                time.sleep(1.05)
            item = dict(n=n, tenant='alpha', key=f'rate-{n}', kind='experiment')
            rows.append(item)
            publish(lab, item)
            item.update(lab.conn.execute("SELECT token_balance, last_refill FROM tenants WHERE name='alpha'").fetchone())
        lab.dispatch()
        metrics = lab.drain()
        assert [r['status'] for r in rows] == [202, 202, 429, 202, 202] and rows[2]['reason'] == 'tenant_rate'
        assert rows[1]['receipt'] == rows[3]['receipt']
        assert len({(r['token_balance'], r['last_refill']) for r in rows[1:4]}) == 1
        refilled = min(2, float(rows[1]['token_balance']) + metrics['refill_s'])
        assert abs(float(rows[4]['token_balance']) + 1 - refilled) < 1e-6


def admission(args):
    from experiments.admission import run
    run(args, Lab)


def active_tenants(args):
    from experiments.active_tenants import run
    run(args, Lab)


GROUPS = dict(ingestion=ingestion, crash=reliability, failover=failover, scheduling=scheduling,
              overload=overload, isolation=isolation, borrowing=borrowing, circuits=circuits,
              active_tenants=active_tenants, admission=admission)


def inside(args):
    from scripts.local_fixture import main as fixtures
    from experiments.report import report
    def expired(*_):
        raise TimeoutError('Lab time budget exhausted')
    signal.signal(signal.SIGALRM, expired)
    signal.alarm(args.timeout)
    os.environ.update(fixtures())
    config = Path('.local/config.json')
    data = json.loads(config.read_text())
    for tenant in data['tenants']:
        tenant.update(token_rate=100000, token_burst=100000, backlog_cap=100000)
    config.write_text(json.dumps(data))
    for name, fn in GROUPS.items():
        if args.experiment in ('all', name):
            print('Running', name, flush=True)
            fn(args)
    report(OUTPUT, args.mode, experiment=args.experiment, trials=args.trials)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--inside', action='store_true', help=argparse.SUPPRESS)
    parser.add_argument('--experiment', choices=(*GROUPS, 'all'), default='all')
    parser.add_argument('--mode', choices=('quick', 'benchmark'), default='quick')
    parser.add_argument('--output', type=Path)
    parser.add_argument('--seed', type=int, default=20261202)
    parser.add_argument('--trials', type=int)
    parser.add_argument('--timeout', type=int, default=1800)
    args = parser.parse_args()
    minimum = 1 if args.mode == 'quick' else 3
    if args.trials is None:
        args.trials = minimum
    args.noisy, args.healthy = (48, 16) if args.mode == 'quick' else (240, 80)
    if not (minimum <= args.trials <= 10 and 0 <= args.seed < 2**32 and 1 <= args.timeout <= 7200):
        parser.error(f'Expected {minimum}..10 trials, a uint32 seed and a 1..7200 second timeout')
    if args.output and (not args.output.is_absolute() or not args.inside and args.output.exists()):
        parser.error('Supply a new absolute output directory')
    if args.inside:
        if ROOT != Path('/service') or not OUTPUT.is_mount():
            parser.error('Internal Compose entry point only')
        inside(args)
    else:
        host(args)


if __name__ == '__main__':
    main()
