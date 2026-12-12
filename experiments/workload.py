"""Bounded offers and a seeded, instrumented instance of the existing dispatcher."""
import hashlib
import json
import os
import random
import signal
import time
from concurrent.futures import ThreadPoolExecutor, wait
from pathlib import Path
from threading import Event

from app.dispatcher import Dispatcher, open_scheduler
from app.metrics import emit
from app.settings import load_settings, load_signing_keys
from app.worker import make_client, send_once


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
    pending = set()
    with ThreadPoolExecutor(max_workers=lab.raw['publishers']) as executor:
        for item in items:
            time.sleep(max(0, lab.raw['start_mono'] + item['due_s'] - time.monotonic()))
            done, pending = wait(pending, timeout=0)
            for future in done:
                future.result()
            if len(pending) == lab.raw['pending_limit']:
                item.update(reason='driver_full', missed_at=time.monotonic())
            else:
                pending.add(executor.submit(publish, lab, item))
            lab.sample()
        for future in pending:
            future.result(timeout=10)


def dispatcher():
    settings = load_settings()
    signing_keys = load_signing_keys()
    stop = Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    with open_scheduler(settings) as conn, make_client(settings.workers) as client:
        with ThreadPoolExecutor(max_workers=settings.workers) as executor:
            def send(claim):
                emit('outbound_call', delivery_id=claim.id, claim_number=claim.claim_number)
                result = send_once(client, claim, signing_keys)
                emit('outbound_result', delivery_id=claim.id, claim_number=claim.claim_number,
                     outcome=result.reason, status=result.status)
                return result
            d = Dispatcher(conn, settings, executor, send, stop,
                           uniform=random.Random(int(os.environ['EXPERIMENT_SEED'])).uniform)
            emit('dispatcher_ready', settings={k: v for k, v in vars(settings).items()
                                               if k not in ('database_url', 'tenants')})
            # Preloaded trials release an already initialized dispatcher at a common point.
            release = Path(os.environ['EXPERIMENT_RELEASE'])
            end = time.monotonic() + 300
            while not release.exists() and not stop.is_set():
                if time.monotonic() >= end:
                    raise TimeoutError('Dispatcher release missing')
                stop.wait(0.01)
            triggered = conn.execute('SELECT clock_timestamp() AS t').fetchone()['t']
            emit('dispatcher_released', triggered_at=triggered.isoformat())
            d.run()
            emit('dispatcher_done', outstanding=len(d.pending))


if __name__ == '__main__':
    dispatcher()
