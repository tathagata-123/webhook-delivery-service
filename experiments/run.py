"""Isolated Docker launcher and five finite experiments. No installed state is reset."""
import argparse
import json
import os
import platform
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4


def command(args, **kwargs):
    return subprocess.run(args, check=True, timeout=kwargs.pop('timeout', 120), **kwargs)


def host(args):
    root = Path(__file__).resolve().parents[1]
    output = (root / args.output).resolve()
    output.mkdir(parents=True, exist_ok=False)  # Never overwrite an earlier campaign.
    def capture(cmd):
        return command(cmd, capture_output=True, text=True).stdout.strip()
    metadata = {'git_commit': capture(['git', 'rev-parse', 'HEAD']),
                'dirty': bool(capture(['git', 'status', '--porcelain'])),
                'os': platform.platform(), 'cpu': platform.processor(), 'logical_cpus': os.cpu_count(),
                'container_limits': {'lab': '4 CPUs / 2 GiB', 'postgres': '2 CPUs / 1 GiB'}}
    if sys.platform == 'darwin':
        metadata.update(cpu=capture(['sysctl', '-n', 'machdep.cpu.brand_string']),
                        memory_bytes=int(capture(['sysctl', '-n', 'hw.memsize'])))
    else:
        metadata['memory_bytes'] = os.sysconf('SC_PAGE_SIZE') * os.sysconf('SC_PHYS_PAGES')
    (output / 'host.json').write_text(json.dumps(metadata, indent=2)+'\n')
    project = 'webhook-exp-' + uuid4().hex[:12]
    env = {**os.environ, 'PHASE4_OUTPUT': str(output)}
    dc = ['docker', 'compose', '-p', project, '-f', str(root/'experiments/compose.yaml')]
    print('Isolated project:', project, 'Results:', output, flush=True)
    try:
        command(dc + ['build', 'lab'], env=env, timeout=300)
        command(dc + ['up', '-d', '--wait', 'db'], env=env)
        forwarded = sys.argv[1:]
        command(dc + ['run', '--rm', '--use-aliases', 'lab', 'python', '-m', 'experiments.run', '--inside',
                      *forwarded], env=env, timeout=args.timeout)
    finally:
        # This random project and its newly created volume belong exclusively to this run.
        command(dc + ['down', '-v', '--remove-orphans', '--rmi', 'local', '--timeout', '15'], env=env)


class Lab:
    def __init__(self, args, name, seed, **overrides):
        import httpx
        import psycopg
        from psycopg.conninfo import conninfo_to_dict, make_conninfo
        from scripts.isolated import disposable_database
        from psycopg.rows import dict_row
        from tempfile import TemporaryDirectory
        from contextlib import ExitStack
        self.args, self.name, self.seed = args, name, seed
        self.stack = ExitStack()
        self.processes, self.logs, self.samples = {}, {}, []
        self.log_rows, self.log_offsets = {}, {}
        self.directory = Path(self.stack.enter_context(TemporaryDirectory()))
        self.output = Path('/results')
        self.env = {**os.environ, 'WORKERS': '8', 'TENANT_CONCURRENCY': '8',
            'ENDPOINT_CONCURRENCY': '8', 'GLOBAL_CAP': '100000', 'DELIVERY_LIFETIME': '300',
            'MAX_CLAIMS': '100', 'LEASE_SECONDS': '15', 'RETRY_BASE': '0.1', 'RETRY_CAP': '1',
            'POLL_INTERVAL': '0.01', 'SCHEDULING_POLICY': 'fifo', 'CIRCUIT_BREAKER_ENABLED': 'false',
            'CIRCUIT_BREAKER_FAILURE_THRESHOLD': '3', 'CIRCUIT_BREAKER_COOLDOWN_SECONDS': '2',
            'EXPERIMENT_SEED': str(seed), 'EXPERIMENT_RELEASE': str(self.directory/'release')}
        self.env.update({k.upper(): str(v).lower() for k, v in overrides.items()})
        self.tokens = json.loads(Path('.local/tokens.json').read_text())
        config = json.loads(Path(self.env['CONFIG_PATH']).read_text())
        self.tenants = {t['name']: t['id'] for t in config['tenants']}
        values = dict(line.split('=', 1) for line in Path('.local/compose.env').read_text().splitlines())
        try:
            sender = self.stack.enter_context(disposable_database())
            receiver = self.stack.enter_context(disposable_database())
            self.run_tool('scripts.bootstrap', DATABASE_URL=sender)
            self.run_tool('scripts.init_receiver', ADMIN_DATABASE_URL=sender,
                          RECEIVER_DATABASE=conninfo_to_dict(receiver)['dbname'],
                          SENDER_RUNTIME_PASSWORD=values['SENDER_RUNTIME_PASSWORD'],
                          RECEIVER_PASSWORD=values['RECEIVER_PASSWORD'])
            self.conn = self.stack.enter_context(psycopg.connect(sender, autocommit=True, row_factory=dict_row,
                connect_timeout=3, options='-c statement_timeout=5000 -c lock_timeout=2000'))
            self.rc = self.stack.enter_context(psycopg.connect(receiver, autocommit=True, row_factory=dict_row,
                connect_timeout=3, options='-c statement_timeout=5000 -c lock_timeout=2000'))
            self.env.pop('TEST_DATABASE_URL')
            self.env['DATABASE_URL'] = make_conninfo(sender, user='sender_runtime', password=values['SENDER_RUNTIME_PASSWORD'])
            self.receiver_url = make_conninfo(receiver, user='receiver_runtime', password=values['RECEIVER_PASSWORD'])
            self.client = self.stack.enter_context(httpx.Client(base_url='http://127.0.0.1:8000',
                trust_env=False, timeout=5, limits=httpx.Limits(max_connections=8, max_keepalive_connections=8)))
            self.receiver = self.stack.enter_context(httpx.Client(base_url='http://127.0.0.1:9000', trust_env=False, timeout=3))
            self.start('api', ['uvicorn', 'app.api:create_app', '--factory', '--host', '0.0.0.0', '--port', '8000',
                               '--no-access-log', '--log-level', 'error'])
            self.start('receiver', ['uvicorn', 'receiver.app:create_app', '--factory', '--host', '0.0.0.0', '--port', '9000',
                                    '--no-access-log', '--log-level', 'error'])
            self.until(lambda: self.healthy(self.client, '/readyz') and self.healthy(self.receiver, '/healthz'), 15)
            self.last_sample = 0
            self.release = None
        except BaseException:
            self.close()
            raise

    def run_tool(self, module, **options):
        command([sys.executable, '-m', module], env={**self.env, **options}, stdout=subprocess.DEVNULL, timeout=30)

    def now(self):
        return self.conn.execute('SELECT clock_timestamp() AS t').fetchone()['t'].isoformat()

    @staticmethod
    def healthy(client, path):
        import httpx
        try:
            return client.get(path).status_code == 200
        except httpx.TransportError:
            return False

    def start(self, name, argv):
        path = self.directory / (name + '.log')
        self.logs[name] = path
        env = self.env.copy()
        if name in ('receiver', 'dispatcher'):
            env['SIGNING_PATH'] = '/service/.local/signing.json'
        if name == 'receiver':
            env.pop('DATABASE_URL')
            env.update(RECEIVER_DATABASE_URL=self.receiver_url, RECEIVER_FAULTS='1')
        with path.open('ab') as stream:
            self.processes[name] = subprocess.Popen(argv, env=env, stdout=stream, stderr=stream)

    def stop(self, name, kill=False):
        process = self.processes.pop(name, None)
        if process is not None:
            if kill:
                process.kill()
            else:
                process.terminate()
            try:
                process.wait(timeout=12)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
                if not kill:
                    raise TimeoutError(name + ' failed graceful shutdown')
            if not kill and process.returncode not in ((0,) if name=='dispatcher' else (0,-15)):
                raise RuntimeError(name + ' exited ' + str(process.returncode))

    def events(self, name):
        rows = self.log_rows.setdefault(name, [])
        if name in self.logs:
            with self.logs[name].open() as stream:
                stream.seek(self.log_offsets.get(name, 0))
                while True:
                    offset = stream.tell()
                    line = stream.readline()
                    if not line.endswith('\n'):
                        self.log_offsets[name] = offset
                        break
                    try:
                        rows.append(json.loads(line))
                    except ValueError:
                        pass
        return rows

    def dispatch(self):
        ready_before = sum(r.get('event')=='dispatcher_ready' for r in self.events('dispatcher'))
        release_file = Path(self.env['EXPERIMENT_RELEASE'])
        release_file.unlink(missing_ok=True)
        self.process_started_at = self.now()
        self.start('dispatcher', [sys.executable, '-m', 'experiments.workload'])
        self.until(lambda: sum(r.get('event')=='dispatcher_ready' for r in self.events('dispatcher'))>ready_before, 10)
        self.release = self.now()
        release_file.touch()
        return self.release

    def until(self, condition, timeout=120, tick=None):
        end = time.monotonic()+timeout
        while time.monotonic() < end:
            for name, process in self.processes.items():
                if process.poll() is not None:
                    raise RuntimeError(name+' stopped: '+self.logs[name].read_text()[-3000:])
            if condition():
                return
            if tick:
                tick()
            time.sleep(0.05)
        raise TimeoutError(self.name+' condition exceeded '+str(timeout)+' seconds')

    def create_endpoint(self, tenant='alpha'):
        url = f'http://receiver:9000/hooks/{self.tenants[tenant]}/orders'
        response = self.client.post('/v1/endpoints', headers=self.headers(tenant),
                                    json={'url': url, 'event_types': ['experiment']})
        assert response.status_code == 201, response.text
        return response.json()['endpoint_id']

    def headers(self, tenant):
        return {'Authorization': 'Bearer '+self.tokens[tenant], 'Content-Type': 'application/json'}

    def publish(self, tenant, key, raw):
        import httpx
        try:
            response = self.client.post('/v1/events', headers={**self.headers(tenant), 'Idempotency-Key': key}, content=raw)
            data = response.json()
            return {'status': response.status_code, 'reason': data.get('detail', 'accepted'),
                    'receipt': data if response.status_code == 202 else None}
        except httpx.TransportError as exc:
            return {'status': 0, 'reason': type(exc).__name__, 'receipt': None}

    def fault(self, endpoint, **options):
        from scripts.isolated import configure_fault
        configure_fault(self.rc, endpoint, **options)

    def sample_if_due(self):
        if time.monotonic()-self.last_sample < 0.1:
            return
        self.last_sample = time.monotonic()
        rows = self.conn.execute('''SELECT t.name, count(*) FILTER (WHERE state IN ('ready','leased')) AS outstanding,
            count(*) FILTER (WHERE state='leased') AS leased, count(*) FILTER (WHERE state='succeeded') AS succeeded,
            COALESCE(max(EXTRACT(EPOCH FROM clock_timestamp()-available_at)) FILTER
             (WHERE state='ready' AND available_at<=clock_timestamp() AND deadline>clock_timestamp() AND claim_count<%s),0) AS oldest
            FROM deliveries d JOIN tenants t ON t.id=d.tenant_id GROUP BY t.name''', (int(self.env['MAX_CLAIMS']),)).fetchall()
        futures = [r for r in self.events('dispatcher') if r.get('event') == 'futures']
        self.samples.append({'at': self.now(), 'tenants': rows,
                             'workers': futures[-1]['outstanding'] if futures else 0})

    def drain(self):
        self.until(lambda: self.conn.execute("SELECT count(*) AS n FROM deliveries WHERE state IN ('ready','leased')").fetchone()['n']==0,
                   self.args.trial_timeout, self.sample_if_due)
        self.sample_if_due()
        self.stop('dispatcher')

    def save(self, extra=None):
        from experiments.report import save_trial
        return save_trial(self, extra or {})

    def close(self):
        errors = []
        for name in list(self.processes):
            try:
                self.stop(name)
            except Exception as exc:
                errors.append(str(exc))
        # Close clients and observers before dropping only the randomly named trial DBs.
        self.stack.close()
        if errors:
            raise RuntimeError('; '.join(errors))

    def __enter__(self):
        return self

    def __exit__(self, error_type, error, traceback):
        if error_type:
            (self.output/(self.name+'-failure.txt')).write_text(str(error)+'\n'+
                '\n'.join(name+':\n'+path.read_text()[-6000:] for name,path in self.logs.items()))
        self.close()


def reliability(args, kind):
    from experiments.workload import burst
    with Lab(args, kind, args.seed, workers=1, lease_seconds=2 if kind=='crash' else 15) as lab:
        endpoint = lab.create_endpoint()
        lab.fault(endpoint, **({'gate_once': True} if kind=='crash' else {'commit_delay': 6}))
        burst(lab, 'alpha', 1)
        initial_release = lab.dispatch()
        extra = {}
        if kind == 'crash':
            lab.until(lambda: lab.rc.execute('SELECT gate_entered FROM faults').fetchone()['gate_entered'], 10)
            old = lab.conn.execute('''SELECT d.id,d.claim_count,d.lease_until,d.state,a.claim_number
                FROM deliveries d JOIN attempts a ON a.delivery_id=d.id AND a.claim_number=d.claim_count
                WHERE a.finished_at IS NULL''').fetchone()
            assert old['state']=='leased' and old['claim_number']==1
            extra.update(before_crash=old, crash_at=lab.now())
            lab.stop('dispatcher', kill=True)
            lab.fault(endpoint, release=True)
            extra['restart_release_at'] = lab.dispatch()
            extra['restart_at'] = lab.process_started_at
            lab.release = initial_release
        lab.drain()
        row = lab.conn.execute('SELECT * FROM deliveries').fetchone()
        attempts = lab.conn.execute('SELECT * FROM attempts ORDER BY claim_number').fetchall()
        arrivals = lab.rc.execute('SELECT * FROM arrivals').fetchall()
        assert row['state']=='succeeded' and row['claim_count']==len(attempts)>=2
        assert all(a['delivery_id']==row['id'] and a['claim_number']==n and a['finished_at']
                   for n,a in enumerate(attempts,1))
        assert len(arrivals)==1 and arrivals[0]['requests']>=2
        assert lab.rc.execute('SELECT count(*) AS n FROM inbox').fetchone()['n']==1
        assert lab.rc.execute('SELECT sum(effects) AS n FROM business').fetchone()['n']==1
        assert attempts[0]['outcome']==('lease_expired' if kind=='crash' else 'timeout')
        extra.update(attempts=attempts, receiver_arrivals=arrivals,
                     receiver_timeline=lab.events('receiver'), sender_timeline=lab.events('dispatcher'))
        if kind=='crash':
            from datetime import datetime
            assert old['id']==row['id'] and old['lease_until']==attempts[0]['lease_until']
            assert attempts[1]['claimed_at']>=old['lease_until']
            extra.update(recovered_claim_at=attempts[1]['claimed_at'], success_at=row['terminal_at'],
                         recovery_from_restart_s=(row['terminal_at']-datetime.fromisoformat(extra['restart_at'])).total_seconds(),
                         recovery_after_expiry_s=(attempts[1]['claimed_at']-old['lease_until']).total_seconds())
        lab.save(extra)


def scheduling(args):
    from experiments.workload import burst
    for trial in range(args.trials):
        seed = args.seed+trial
        for policy in (['baseline','fifo','fair'] if trial%2==0 else ['baseline','fair','fifo']):
            with Lab(args, f'scheduling-{trial}-{policy}', seed,
                     scheduling_policy='fifo' if policy=='baseline' else policy) as lab:
                if policy!='baseline':
                    alpha = lab.create_endpoint('alpha')
                    lab.fault(alpha, slow_headers=0.06)
                    burst(lab, 'alpha', args.noisy)
                beta = lab.create_endpoint('beta')
                lab.fault(beta, slow_headers=0.005)
                burst(lab, 'beta', args.healthy)
                lab.dispatch()
                lab.drain()
                lab.save({'trial': trial, 'policy': policy, 'receiver_delays_s': {'alpha': 0.06, 'beta': 0.005}})


def overload(args):
    from experiments.workload import burst, offers, payload
    from datetime import datetime
    with Lab(args, 'capacity', args.seed, workers=4, endpoint_concurrency=4, tenant_concurrency=4) as lab:
        endpoint = lab.create_endpoint()
        lab.fault(endpoint, slow_headers=0.06)
        burst(lab, 'alpha', max(100, args.healthy))
        lab.dispatch()
        lab.drain()
        result = lab.save({'receiver_delay_s': 0.06})
        capacity = result['tenants']['alpha']['throughput_s']
    with Lab(args, 'overload', args.seed, workers=4, endpoint_concurrency=4, tenant_concurrency=4,
             global_cap=30) as lab:
        with lab.conn.transaction():
            lab.conn.execute('SELECT singleton FROM admission_guard FOR UPDATE')
            lab.conn.execute('UPDATE tenants SET backlog_cap=20')
        for tenant in ('alpha','beta'):
            lab.fault(lab.create_endpoint(tenant), slow_headers=0.06)
        lab.dispatch()
        stages = [('normal',capacity*0.5,args.stage_seconds), ('overload',capacity*2,args.stage_seconds),
                  ('recovery',capacity*0.5,args.stage_seconds)]
        observations = offers(lab, stages)
        draining = lab.now()
        lab.drain()
        accepted = [r for r in observations if r['status']==202]
        assert all(r['status'] in (202,429,503) for r in observations), 'Unexpected generator/transport failure'
        assert any(r['reason'] in ('tenant_backlog','global_backlog') for r in observations)
        assert lab.conn.execute('SELECT count(*) AS n FROM events').fetchone()['n']==len(accepted)
        assert lab.conn.execute('SELECT count(*) AS n FROM deliveries').fetchone()['n']==len(accepted)
        ids = {r['receipt']['event_id'] for r in accepted}
        assert ids=={str(r['id']) for r in lab.conn.execute('SELECT id FROM events')}
        assert all(len(r['receipt']['deliveries'])==1 for r in accepted)
        assert all(sum(t['outstanding'] for t in s['tenants'])<=30 and
                   all(t['outstanding']<=20 for t in s['tenants']) and s['workers']<=4 for s in lab.samples)
        lab.save({'estimated_capacity_s':capacity, 'stages':stages, 'offers':observations,
                  'drain_started_at':draining,
                  'drain_seconds':max(0,(lab.conn.execute('SELECT max(terminal_at) AS t FROM deliveries').fetchone()['t']-
                                        datetime.fromisoformat(draining)).total_seconds()),
                  'drain_and_shutdown_seconds':(datetime.fromisoformat(lab.now())-datetime.fromisoformat(draining)).total_seconds()})
    with Lab(args, 'rate-limit', args.seed) as lab:
        lab.create_endpoint()
        with lab.conn.transaction():
            lab.conn.execute('SELECT singleton FROM admission_guard FOR UPDATE')
            lab.conn.execute('UPDATE tenants SET token_rate=1,token_burst=2,token_balance=2,last_refill=clock_timestamp()')
        raw = payload(lab.seed, 0)
        observations = [lab.publish('alpha', 'rate-'+str(n), raw) for n in range(6)]
        assert [r['status'] for r in observations]==[202,202,429,429,429,429]
        time.sleep(1.1)
        observations.append(lab.publish('alpha', 'rate-recovered', raw))
        assert observations[-1]['status']==202
        assert lab.conn.execute('SELECT count(*) AS n FROM events').fetchone()['n']==3
        lab.dispatch()
        lab.drain()
        lab.save({'offers': observations, 'refill_rate_s':1, 'burst':2})


def circuits(args):
    from experiments.workload import burst
    for trial in range(args.trials):
        for enabled in ([False,True] if trial%2==0 else [True,False]):
            with Lab(args, f'circuits-{trial}-{str(enabled).lower()}', args.seed+trial,
                     circuit_breaker_enabled=enabled) as lab:
                endpoints = {t:lab.create_endpoint(t) for t in ('alpha','beta')}
                lab.dispatch()
                for tenant in endpoints:
                    burst(lab,tenant,1,'warmup')
                lab.drain()
                lab.fault(endpoints['alpha'], slow_headers=0.15)
                lab.fault(endpoints['beta'], slow_headers=0.005)
                burst(lab,'alpha',args.noisy)
                burst(lab,'beta',args.healthy)
                lab.fault(endpoints['alpha'], statuses=[503]*32, slow_headers=0.15)
                outage_at = lab.dispatch()
                end = time.monotonic()+args.outage_seconds
                while time.monotonic()<end:
                    row = lab.rc.execute('SELECT cardinality(statuses) AS n FROM faults WHERE endpoint_id=%s',
                                          (endpoints['alpha'],)).fetchone()
                    if row['n']<16:
                        lab.fault(endpoints['alpha'], statuses=[503]*32, slow_headers=0.15)
                    lab.sample_if_due()
                    time.sleep(0.05)
                lab.fault(endpoints['alpha'], slow_headers=0.15)
                recovered_at = lab.now()
                lab.drain()
                lab.save({'trial':trial,'enabled':enabled,'outage_at':outage_at,'recovered_at':recovered_at,
                          'outage_seconds':args.outage_seconds,'receiver_delays_s':{'alpha':0.15,'beta':0.005}})


def inside(args):
    from scripts.local_fixture import main as fixtures
    fixtures()
    config = Path('.local/config.json')
    data = json.loads(config.read_text())
    for tenant in data['tenants']:
        tenant.update(token_rate=100000,token_burst=100000,backlog_cap=100000)
    config.write_text(json.dumps(data))  # Only the lab's tmpfs fixture.
    os.environ['DATABASE_URL'] = os.environ['TEST_DATABASE_URL']
    if args.experiment in ('all','verification'):
        for name,cmd in [('tests',[sys.executable,'-m','pytest','-q','-p','no:cacheprovider']),
                         ('subscriptions',[sys.executable,'-m','scripts.subscription_demo'])]:
            with open('/results/'+name+'.txt','w') as stream:
                command(cmd,stdout=stream,stderr=subprocess.STDOUT,timeout=180)
            print('Passed:',name,flush=True)
    for name,fn in [('crash',lambda a:reliability(a,'crash')),('duplicate',lambda a:reliability(a,'duplicate')),
                    ('scheduling',scheduling),('overload',overload),('circuits',circuits)]:
        if args.experiment in ('all',name):
            print('Running:',name,flush=True)
            fn(args)
    from experiments.report import report
    report(Path('/results'))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--inside',action='store_true',help=argparse.SUPPRESS)
    parser.add_argument('--experiment',choices=['all','verification','crash','duplicate','scheduling','overload','circuits'],default='all')
    parser.add_argument('--mode',choices=['quick','benchmark'],default='quick')
    parser.add_argument('--output',default='experiments/results/run-'+time.strftime('%Y%m%d-%H%M%S'))
    parser.add_argument('--seed',type=int,default=20261202)
    parser.add_argument('--trials',type=int,default=3)
    parser.add_argument('--healthy',type=int)
    parser.add_argument('--noisy',type=int)
    parser.add_argument('--stage-seconds',type=float,default=4)
    parser.add_argument('--outage-seconds',type=float,default=5)
    parser.add_argument('--trial-timeout',type=float,default=180)
    parser.add_argument('--timeout',type=float,default=1800)
    args=parser.parse_args()
    args.healthy = args.healthy if args.healthy is not None else (1000 if args.mode=='benchmark' else 60)
    args.noisy = args.noisy if args.noisy is not None else (2000 if args.mode=='benchmark' else 180)
    if not (1<=args.trials<=10 and 1<=args.healthy<=10000 and 1<=args.noisy<=20000
            and 1<=args.stage_seconds<=60 and 3<=args.outage_seconds<=30 and 1<=args.trial_timeout<=600 and 30<=args.timeout<=7200):
        parser.error('Workload outside finite supported bounds')
    if args.inside:
        inside(args)
    else:
        host(args)


if __name__=='__main__':
    main()
