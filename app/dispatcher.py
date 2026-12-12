"""One scheduler session, one accounting thread, at most W submitted HTTP futures."""
import logging
import random
import signal
import time
from collections import Counter
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from uuid import UUID

import psycopg
from psycopg.rows import dict_row

from app import queue_store
from app.circuit_breaker import CircuitBreaker
from app.metrics import emit
from app.settings import load_settings, load_signing_keys
from app.worker import make_client, send_once


LOCK_ID = 846237190214  # Fixed session advisory lock, scoped to this database.
log = logging.getLogger(__name__)


class SchedulerError(RuntimeError):
    """Safe to report at process exit. Never include exception messages or request data."""


class ShutdownFlag:
    """Only the main thread reads or writes this flag, even during a signal."""
    def __init__(self):
        self.requested = False
        for signum in (signal.SIGTERM, signal.SIGINT):
            signal.signal(signum, self.set)

    def set(self, *_):
        # Event.set() could deadlock if the signal interrupted Event.wait().
        self.requested = True

    def is_set(self):
        return self.requested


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
            raise SchedulerError('Another dispatcher holds the scheduler advisory lock')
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
        self.clock = clock
        self.circuit_breaker = (CircuitBreaker(settings.circuit_breaker_failure_threshold,
                                              settings.circuit_breaker_cooldown_seconds, clock)
                                if settings.circuit_breaker_enabled else None)
        self.pending = {}
        self.submit_error = None
        self.roster = sorted(UUID(t['id']) for t in settings.tenants)
        self.last_tenant = None
        self.peak = 0

    def claim_next(self):
        # Recompute from at most W local futures for every slot, including expired calls.
        tenants = Counter(c.tenant_id for c in self.pending.values())
        endpoints = Counter(c.endpoint_id for c in self.pending.values())
        active_ids = [c.id for c in self.pending.values()]
        blocked_tenants = {t for t, n in tenants.items() if n >= self.settings.tenant_concurrency}
        blocked_endpoints = {e for e, n in endpoints.items() if n >= self.settings.endpoint_concurrency}
        if self.circuit_breaker:
            blocked_endpoints.update(self.circuit_breaker.blocked_endpoints(endpoints))

        if self.settings.scheduling_policy == 'fifo':
            return queue_store.claim_one(self.conn, self.settings, blocked_tenants, blocked_endpoints, active_ids)

        start = self.roster.index(self.last_tenant) + 1 if self.last_tenant is not None else 0
        for tenant in self.roster[start:] + self.roster[:start]:
            if self.stop.is_set():
                break
            if tenant in blocked_tenants:
                continue
            claim = queue_store.claim_one(self.conn, self.settings, tenant_id=tenant,
                                          blocked_endpoints=blocked_endpoints, active_ids=active_ids)
            if claim is not None:
                self.last_tenant = tenant
                return claim
        return None

    def _trace(self, action, claim):
        emit('futures', action=action, monotonic_s=self.clock(), outstanding=len(self.pending),
             peak=self.peak, tenant_id=claim.tenant_id, endpoint_id=claim.endpoint_id,
             delivery_id=claim.id, claim_number=claim.claim_number)

    def _observe(self, future, *, settle):
        claim = self.pending[future]
        try:
            outcome = future.result()
        except BaseException as exc:
            log.error('Worker failed delivery=%s claim_number=%s exception=%s',
                      claim.id, claim.claim_number, type(exc).__name__)
            if settle and self.circuit_breaker:
                self.circuit_breaker.inconclusive(claim.endpoint_id, 'worker_exception')
        else:
            if not settle:
                return
            accepted = queue_store.settle(self.conn, claim, outcome, self.settings, self.uniform)
            if self.circuit_breaker:
                if accepted:
                    self.circuit_breaker.record(claim.endpoint_id, outcome)
                else:
                    self.circuit_breaker.inconclusive(claim.endpoint_id, 'stale_settlement')
        finally:
            # A failed COMMIT must not cause a second observation during shutdown.
            del self.pending[future]
            self._trace('remove', claim)

    def _submit(self, claim):
        # The pool can enqueue work and then raise while starting a thread.
        registered = Future()

        def send_when_registered(claim):
            registered.result()
            return self.send(claim)

        try:
            future = self.executor.submit(send_when_registered, claim)
            self.pending[future] = claim
            self.peak = max(self.peak, len(self.pending))
            self._trace('add', claim)
            if self.circuit_breaker:
                self.circuit_breaker.submitted(claim.endpoint_id)
        except BaseException:
            registered.cancel()
            raise
        registered.set_result(None)

    def step(self):
        for future in list(self.pending):
            if future.done():
                self._observe(future, settle=True)

        # Inherited leases stay ineligible until expiry. They own no local workers.
        queue_store.sweep(self.conn, self.settings, self.uniform)  # Even with no free slots.
        while not self.stop.is_set() and len(self.pending) < self.settings.workers:
            claim = self.claim_next()
            if claim is None or self.stop.is_set():
                break
            try:
                self._submit(claim)
            except Exception as exc:
                self.submit_error = SchedulerError(
                    f'Submission failed delivery={claim.id} claim_number={claim.claim_number} '
                    f'exception={type(exc).__name__}. Restart to recover the lease.')
                self.stop.set()
                break

    def run(self):
        try:
            while self.pending or not self.stop.is_set():
                self.step()
                if self.pending:
                    wait(self.pending, timeout=self.settings.poll_interval, return_when=FIRST_COMPLETED)
                elif not self.stop.is_set():
                    time.sleep(self.settings.poll_interval)
            if self.submit_error:
                raise self.submit_error
        finally:
            # Fatal session error: wait for workers without further SQL or health decisions.
            for future in list(self.pending):
                self._observe(future, settle=False)


def main():
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(message)s')
    logging.getLogger('httpx').setLevel(logging.WARNING)
    stop = ShutdownFlag()
    try:
        settings = load_settings()
        signing_keys = load_signing_keys()
        # Session/lock outlive the executor; client closes only after its workers stop.
        with open_scheduler(settings) as conn, make_client(settings.workers) as client:
            with ThreadPoolExecutor(max_workers=settings.workers) as executor:
                dispatcher = Dispatcher(conn, settings, executor,
                                        lambda claim: send_once(client, claim, signing_keys), stop)
                dispatcher.run()
    except Exception as exc:
        log.error('Dispatcher stopped: %s', exc if isinstance(exc, SchedulerError) else type(exc).__name__)
        raise SystemExit(1) from None


if __name__ == '__main__':
    main()
