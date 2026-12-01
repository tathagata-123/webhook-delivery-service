"""One scheduler session, one accounting thread, at most W submitted HTTP futures."""
import json
import logging
import os
import random
import signal
import time
from collections import Counter
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path
from threading import Event
from uuid import UUID

import psycopg
from psycopg.rows import dict_row

from app import queue_store
from app.circuit_breaker import CircuitBreaker
from app.metrics import emit
from app.settings import load_settings
from app.worker import make_client, send_once


LOCK_ID = 846237190214  # Fixed session advisory lock, scoped to this database.
log = logging.getLogger(__name__)


def open_scheduler(settings):
    conn = psycopg.connect(settings.database_url, autocommit=True, row_factory=dict_row,
                           connect_timeout=3, application_name='webhook-dispatcher',
                           options='-c timezone=UTC -c default_transaction_isolation=read\\ committed '
                                   '-c lock_timeout=500 -c statement_timeout=3000 '
                                   '-c idle_in_transaction_session_timeout=5000',
                           keepalives_idle=5, keepalives_interval=2, keepalives_count=3)
    try:
        locked = conn.execute('SELECT pg_try_advisory_lock(%s) AS locked', (LOCK_ID,)).fetchone()['locked']
        if not locked:
            log.error('Another dispatcher holds the scheduler advisory lock')
            raise RuntimeError('Another dispatcher holds the scheduler advisory lock')
    except BaseException:
        conn.close()
        raise
    return conn  # Closing this dedicated session releases the lock; never reconnect it.


class Dispatcher:
    def __init__(self, conn, settings, executor, send, stop, uniform=random.uniform, clock=time.monotonic):
        self.conn = conn
        self.settings = settings
        self.executor = executor
        self.send = send
        self.stop = stop
        self.uniform = uniform
        self.circuit_breaker = (CircuitBreaker(settings.circuit_breaker_failure_threshold,
                                              settings.circuit_breaker_cooldown_seconds, clock)
                                if settings.circuit_breaker_enabled else None)
        self.pending = {}
        self.starting = True
        self.accepting = True
        self.submit_failed = False
        self.roster = sorted(UUID(t['id']) for t in settings.tenants)
        self.last_tenant = None
        self.peak = 0

    def claim_next(self, blocked_tenants, blocked_endpoints, active_ids):
        if self.settings.scheduling_policy == 'fifo':
            return queue_store.claim_one(self.conn, self.settings, blocked_tenants, blocked_endpoints, active_ids)
        # Strictly after the last successful tenant, wrapping once; idle turns do not advance it.
        start = 0
        if self.last_tenant is not None:
            start = (self.roster.index(self.last_tenant) + 1) % len(self.roster)
        for offset in range(len(self.roster)):
            tenant = self.roster[(start + offset) % len(self.roster)]
            if tenant in blocked_tenants:
                continue
            claim = queue_store.claim_one(self.conn, self.settings, blocked_tenants,
                                          blocked_endpoints, active_ids, tenant_id=tenant)
            if claim is not None:
                self.last_tenant = tenant
                return claim
        return None

    def step(self):
        # Only this thread reads/writes pending; expired running calls still occupy slots.
        for future, claim in list(self.pending.items()):
            if not future.done():
                continue
            try:
                outcome = future.result()
            except BaseException as exc:
                log.error('Worker failed delivery=%s generation=%s exception=%s; lease retained',
                          claim.id, claim.generation, type(exc).__name__)
                if self.circuit_breaker is not None:
                    self.circuit_breaker.inconclusive(claim.endpoint_id, 'worker_exception')
            else:
                accepted = queue_store.settle(self.conn, claim, outcome, self.settings, self.uniform)
                # settle returns only after COMMIT; rejected results carry no health evidence.
                if self.circuit_breaker is not None:
                    if accepted:
                        self.circuit_breaker.record(claim.endpoint_id, outcome)
                    else:
                        self.circuit_breaker.inconclusive(claim.endpoint_id, 'stale_settlement')
            finally:
                del self.pending[future]
                emit('futures', outstanding=len(self.pending), peak=self.peak)

        queue_store.sweep(self.conn, self.settings, self.uniform)  # Even with no free slots.
        if self.starting:
            inherited = self.conn.execute("SELECT EXISTS (SELECT 1 FROM deliveries WHERE state = 'leased') AS busy").fetchone()['busy']
            if inherited:
                return
            self.starting = False

        tenants = Counter(c.tenant_id for c in self.pending.values())
        endpoints = Counter(c.endpoint_id for c in self.pending.values())
        active_ids = [c.id for c in self.pending.values()]
        while self.accepting and not self.stop.is_set() and len(self.pending) < self.settings.workers:
            blocked_endpoints = {endpoint for endpoint, n in endpoints.items()
                                 if n >= self.settings.endpoint_concurrency}
            if self.circuit_breaker is not None:
                # Recompute per slot: submitting a probe must block the very next claim.
                blocked_endpoints.update(self.circuit_breaker.blocked_endpoints(endpoints))
            claim = self.claim_next(
                [tenant for tenant, n in tenants.items() if n >= self.settings.tenant_concurrency],
                blocked_endpoints,
                active_ids,
            )
            if claim is None or self.stop.is_set():
                break
            try:
                future = self.executor.submit(self.send, claim)
            except Exception as exc:
                log.error('Submit failed delivery=%s exception=%s; stopping claims', claim.id, type(exc).__name__)
                self.accepting = False
                self.submit_failed = True
                break  # This confirmed claim has an orphan lease; recovery will close it.
            self.pending[future] = claim
            if self.circuit_breaker is not None:
                self.circuit_breaker.submitted(claim.endpoint_id)
            self.peak = max(self.peak, len(self.pending))
            emit('futures', outstanding=len(self.pending), peak=self.peak)
            tenants[claim.tenant_id] += 1
            endpoints[claim.endpoint_id] += 1
            active_ids.append(claim.id)

    def run(self):
        try:
            while True:
                if self.stop.is_set():
                    self.accepting = False
                self.step()
                if not self.accepting and not self.pending:
                    break
                # futures.wait/Event.wait use local monotonic time, outside transactions.
                if self.pending:
                    wait(self.pending, timeout=self.settings.poll_interval, return_when=FIRST_COMPLETED)
                else:
                    self.stop.wait(self.settings.poll_interval)
            if self.submit_failed:
                raise RuntimeError('Submission failed; restart to reconcile the orphan lease')
        finally:
            # A DB error is fatal. Never reconnect or send another claim. Observe every
            # remaining future without DB writes; leases cover uncertain outcomes.
            for future, claim in self.pending.items():
                try:
                    future.result()
                except BaseException as exc:
                    log.error('Worker failed while stopping delivery=%s exception=%s', claim.id, type(exc).__name__)
            self.pending.clear()
            emit('futures', outstanding=0, peak=self.peak)


def main():
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(message)s')
    logging.getLogger('httpx').setLevel(logging.WARNING)  # URLs may carry private query values.
    settings = load_settings()
    secrets = json.loads(Path(os.environ.get('SECRETS_PATH', '.local/secrets.json')).read_text())
    stop = Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    try:
        # Session/lock outlive the executor; client closes only after its workers stop.
        with open_scheduler(settings) as conn:
            with make_client(settings.workers) as client:
                with ThreadPoolExecutor(max_workers=settings.workers) as executor:
                    dispatcher = Dispatcher(conn, settings, executor,
                                            lambda claim: send_once(client, claim, secrets), stop)
                    dispatcher.run()
    except Exception as exc:
        # Exception messages can contain URLs, credentials or arbitrary receiver text.
        log.error('Dispatcher stopped: %s', type(exc).__name__)
        raise SystemExit(1)


if __name__ == '__main__':
    main()
