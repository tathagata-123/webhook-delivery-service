"""Bounded offers and a seeded, instrumented instance of the existing dispatcher."""
import json
import os
import random
import signal
import time
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from pathlib import Path
from threading import Event

from app.dispatcher import Dispatcher, open_scheduler
from app.metrics import emit
from app.settings import load_settings, load_signing_keys
from app.worker import make_client, send_once


def payload(seed, number, size=256):
    rng = random.Random(seed + number)
    prefix = json.dumps({'type': 'experiment', 'n': number, 'data': ''}, separators=(',', ':'))
    return prefix[:-2] + ''.join(rng.choices('abcdef0123456789', k=size-len(prefix))) + '"}'


def burst(lab, tenant, count, prefix='cohort'):
    # Sequential preloading gives identical noisy-first queue order in both arms.
    for n in range(count):
        result = lab.publish(tenant, f'{prefix}-{tenant}-{n}', payload(lab.seed, n))
        assert result['status'] == 202, result


def offers(lab, stages, concurrency=8, pending_limit=16):
    """Independent scheduled offers; never queue more than pending_limit futures."""
    records, pending = [], set()
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        number = 0
        for stage, rate, duration in stages:
            start = time.monotonic()
            for n in range(int(rate * duration)):
                due = start + n / rate
                time.sleep(max(0, due - time.monotonic()))
                done = {f for f in pending if f.done()}
                for future in done:
                    records.append(future.result(timeout=0))
                pending -= done
                number += 1
                tenant = ('alpha', 'beta')[number % 2]
                item = {'stage': stage, 'tenant': tenant, 'scheduled': lab.now(),
                        'offer_lateness_s': max(0, time.monotonic()-due), 'pending_before':len(pending)}
                if len(pending) >= pending_limit:
                    records.append({**item, 'status': 0, 'reason': 'generator_full'})
                    continue
                submitted = time.monotonic()
                def submit(tenant=tenant, number=number, item=item, submitted=submitted):
                    began = time.monotonic()
                    result = lab.publish(tenant, f'offered-{number}', payload(lab.seed, number))
                    return {**item, **result, 'client_queue_s': began-submitted,
                            'elapsed_s': time.monotonic()-began}
                pending.add(executor.submit(submit))
                lab.sample_if_due()
            time.sleep(max(0, start + duration - time.monotonic()))
        while pending:
            done, pending = wait(pending, timeout=10, return_when=FIRST_COMPLETED)
            if not done:
                raise TimeoutError('Submission did not finish in 10 seconds')
            records.extend(f.result(timeout=0) for f in done)
    return records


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
            emit('dispatcher_ready')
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


if __name__ == '__main__':
    dispatcher()
