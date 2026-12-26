"""Bounded offers and a seeded, instrumented instance of the existing dispatcher."""
import hashlib
import json
import os
import random
import secrets
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5


def extend_roster(names):
    config = Path(os.environ['CONFIG_PATH'])
    tokens, signing = Path('.local/tokens.json'), Path('.local/signing.json')
    data = json.loads(config.read_text())
    credentials, keys = json.loads(tokens.read_text()), json.loads(signing.read_text())
    for name in names:
        tenant_id = str(uuid5(NAMESPACE_URL, 'webhook-local/' + name))
        credentials[name] = secrets.token_hex(32)
        keys[tenant_id] = secrets.token_hex(32)
        digest = hashlib.sha256(credentials[name].encode()).hexdigest()
        data['tenants'].append(dict(data['tenants'][0], name=name, id=tenant_id, credential_hash=digest))
    for path, value in ((config, data), (tokens, credentials), (signing, keys)):
        path.write_text(json.dumps(value))


def payload(seed, number, kind='experiment', size=256):
    rng = random.Random(seed + number)
    prefix = json.dumps({'type': kind, 'n': number, 'data': ''}, separators=(',', ':'))
    return prefix[:-2] + ''.join(rng.choices('abcdef0123456789', k=size-len(prefix))) + '"}'


def publish(lab, item):
    import httpx
    raw = payload(lab.seed, item['n'], item['kind']).encode()
    headers = {**lab.headers(item['tenant']), 'Idempotency-Key': item['key']}
    item.update(digest=hashlib.sha256(raw).hexdigest(), sent=time.monotonic())
    if 'due_s' in item:
        item['lateness_s'] = item['sent'] - (lab.raw['start_mono'] + item['due_s'])
    try:
        response = lab.client.post('/v1/events', headers=headers, content=raw)
        item.update(status=response.status_code, ended=time.monotonic())
        data = response.json()
        item.update(reason=data.get('detail'), receipt=data if response.status_code == 202 else None)
    except httpx.TransportError as exc:
        item.update(status=0, reason=type(exc).__name__, ended=time.monotonic())


def burst(lab, tenant, count, kind='experiment'):
    for n in range(count):
        item = dict(tenant=tenant, kind=kind, n=n, key=f'{tenant}-{kind}-{n}')
        lab.raw['offers'].append(item)
        publish(lab, item)


def offers(lab, schedule):
    """Use one absolute origin, including across stage boundaries and driver misses."""
    items = lab.raw['offers'] = [dict(item) for item in schedule]
    lab.dispatch()
    limit = lab.raw['pending_limit']
    pending = set()
    with ThreadPoolExecutor(max_workers=lab.raw['publishers']) as executor:
        for item in items:
            due = lab.raw['start_mono'] + item['due_s']
            time.sleep(max(0, due - time.monotonic()))
            # Let a short stall clear without dropping different keys in each arm.
            # Charge the wait to this offer's lateness, never shift later due times.
            timeout = max(0, due + 0.5 - time.monotonic()) if len(pending) == limit else 0
            done, pending = wait(pending, timeout=timeout, return_when=FIRST_COMPLETED)
            for future in done:
                future.result()
            if len(pending) == limit:
                item.update(reason='driver_full', missed_at=time.monotonic())
            else:
                pending.add(executor.submit(publish, lab, item))
            lab.sample()
        for future in pending:
            future.result(timeout=10)


def dispatcher():
    from inspect import signature

    import psycopg

    from app.dispatcher import Dispatcher, ShutdownFlag, open_scheduler
    from app.metrics import emit
    from app.settings import load_settings, load_signing_keys
    from app.worker import make_client, send_once

    settings = load_settings()
    signing_keys = load_signing_keys()
    stop = ShutdownFlag()
    # The comparison harness also runs this driver against earlier sender snapshots.
    options = {'signing_keys': signing_keys} if 'signing_keys' in signature(open_scheduler).parameters else {}
    conn = open_scheduler(settings, stop, **options)
    if conn is None:
        return
    with conn, make_client(settings.workers) as client:
        with ThreadPoolExecutor(max_workers=settings.workers) as executor:
            def send(claim):
                emit('outbound_call', delivery_id=claim.id, claim_number=claim.claim_number)
                result = send_once(client, claim, signing_keys)
                emit('outbound_result', delivery_id=claim.id, claim_number=claim.claim_number,
                     outcome=result.reason, status=result.status)
                return result
            dispatcher_type = Dispatcher
            if os.getenv('EXPERIMENT_ACTIVE_TENANTS'):
                from experiments.active_tenants import MeasuredDispatcher
                dispatcher_type = MeasuredDispatcher
            d = dispatcher_type(conn, settings, executor, send, stop,
                                uniform=random.Random(int(os.environ['EXPERIMENT_SEED'])).uniform)
            emit('dispatcher_ready', settings={k: v for k, v in vars(settings).items()
                                               if k not in ('database_url', 'tenants')})
            # Preloaded trials release an already initialized dispatcher at a common point.
            release = Path(os.environ['EXPERIMENT_RELEASE'])
            end = time.monotonic() + 300
            while not release.exists():
                if stop.is_set():
                    return
                if time.monotonic() >= end:
                    raise TimeoutError('Dispatcher release missing')
                time.sleep(0.01)
            triggered = conn.execute('SELECT clock_timestamp() AS t').fetchone()['t']
            emit('dispatcher_released', triggered_at=triggered.isoformat())
            try:
                d.run()
            except psycopg.Error as exc:
                # Only JSON records survive lab teardown. Keep the cause without
                # exposing parameters, then let the failed process exit.
                # The failover check specifically requires an operational error.
                event = ('dispatcher_session_error' if isinstance(exc, psycopg.OperationalError)
                         else 'dispatcher_sql_error')
                emit(event, exception=type(exc).__name__, sqlstate=exc.sqlstate, outstanding=len(d.pending))
                raise
            emit('dispatcher_done', outstanding=len(d.pending))


if __name__ == '__main__':
    dispatcher()
