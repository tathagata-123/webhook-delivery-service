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
from app.queue_store import LOCK_ID
from app.settings import RosterError, load_settings, load_signing_keys, validate_db_roster, validate_signing_keys
from app.worker import make_client, send_once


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


def open_scheduler(settings, stop=None, *, signing_keys=None):
    """Try once for direct callers, or wait on the same session until promoted or stopped."""
    if signing_keys is not None:
        validate_signing_keys(signing_keys, [t['id'] for t in settings.tenants])
    conn = psycopg.connect(settings.database_url, autocommit=True, row_factory=dict_row,
                           connect_timeout=3, application_name='webhook-dispatcher',
                           options='-c timezone=UTC -c default_transaction_isolation=read\\ committed '
                                   '-c lock_timeout=50 -c statement_timeout=3000 '
                                   '-c idle_in_transaction_session_timeout=5000',
                           keepalives_idle=5, keepalives_interval=2, keepalives_count=3)
    waiting = False
    try:
        if signing_keys is not None:
            validate_db_roster(conn, settings)
        while stop is None or not stop.is_set():
            row = conn.execute('''
                SELECT pg_try_advisory_lock(%s) AS locked, clock_timestamp() AS observed_at
            ''', (LOCK_ID,)).fetchone()
            if row['locked']:
                # Session locks are reentrant. Never poll again after success.
                if stop is not None and stop.is_set():
                    break
                if waiting and signing_keys is not None:
                    validate_db_roster(conn, settings)
                emit('scheduler_promoted', backend_pid=conn.info.backend_pid, observed_at=row['observed_at'])
                return conn
            if stop is None:
                raise SchedulerError('Another dispatcher holds the scheduler advisory lock')
            if not waiting:
                emit('scheduler_waiting', backend_pid=conn.info.backend_pid, observed_at=row['observed_at'])
                waiting = True
            time.sleep(min(0.1, max(0.01, settings.poll_interval)))
    except BaseException:
        conn.close()
        raise
    conn.close()
    return None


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
        self.deferred = {}
        self.sweep_state = queue_store.SweepState()
        self.submit_error = None
        self.roster = sorted(UUID(t['id']) for t in settings.tenants)
        self.last_tenant = None
        self.turn = 0
        self.last_turn = {}
        self.peak = 0

    def claim_next(self, occupied):
        tenants = Counter(tenant for tenant, _ in occupied.values())
        endpoints = Counter(endpoint for _, endpoint in occupied.values())
        active_ids = [delivery_id for delivery_id, _ in occupied]
        settings = self.settings
        hard_tenants = {t for t, n in tenants.items() if n >= settings.tenant_concurrency}
        hard_endpoints = {e for e, n in endpoints.items() if n >= settings.endpoint_concurrency}
        if self.circuit_breaker:
            hard_endpoints.update(self.circuit_breaker.blocked_endpoints(endpoints))

        if settings.scheduling_policy == 'fifo':
            return queue_store.claim_one(self.conn, settings, hard_tenants, hard_endpoints, active_ids)

        passes = self._fair_passes(occupied, tenants, endpoints, hard_tenants, hard_endpoints)
        claim = queue_store.claim_one(self.conn, settings, active_ids=active_ids,
                                      fair_passes=passes, last_tenant=self.last_tenant, stop=self.stop)
        if claim is not None:
            # Only a committed start advances the ring or ages another tenant.
            self.last_tenant = claim.tenant_id
            self.turn += 1
            self.last_turn[claim.tenant_id] = self.turn
        return claim

    def _fair_passes(self, occupied, tenants, endpoints, hard_tenants, hard_endpoints):
        """Yield allowed tenants, excluded endpoints and endpoints ranked last within a tenant."""
        settings = self.settings
        tenant_limit = settings.tenant_soft_concurrency or settings.tenant_concurrency
        endpoint_limit = settings.endpoint_soft_concurrency or settings.endpoint_concurrency
        # Fast completions elsewhere could otherwise bypass a tenant with a slow
        # reservation forever. After W other starts give it first-pass access,
        # still looking for an under-soft sibling before using its hard limits.
        overdue = {t for t in tenants if self.turn - self.last_turn.get(t, 0) >= settings.workers}
        at_soft = {(t, e) for t, e in occupied.values()
                   if endpoints[e] >= endpoint_limit and e not in hard_endpoints}

        preferred, borrowers = [], []
        for tenant in self.roster:
            if tenant in hard_tenants:
                continue
            if tenants[tenant] < tenant_limit or tenant in overdue:
                preferred.append(tenant)
            else:
                borrowers.append(tenant)

        for group in (preferred, borrowers):
            if not group:
                continue
            # Overdue tenants get the hard fallback on their own first turn.
            deferred = {e for t, e in at_soft if t in overdue and t in group}
            excluded = {e for t, e in at_soft if t not in overdue and t in group}
            yield group, hard_endpoints | excluded, deferred
            if excluded:
                # Only these tenants can gain eligible rows by relaxing this limit.
                fallback = {t for t, e in at_soft if e in excluded}
                yield sorted(fallback), hard_endpoints, ()

    def _trace(self, action, claim):
        emit('futures', action=action, monotonic_s=self.clock(), outstanding=len(self.pending),
             peak=self.peak, tenant_id=claim.tenant_id, endpoint_id=claim.endpoint_id,
             delivery_id=claim.id, claim_number=claim.claim_number)

    def _observe(self, future, *, settle):
        claim = self.pending[future]
        result = self.deferred.pop(future, None)
        try:
            if result is None:
                result = queue_store.Settlement(future.result())
        except BaseException as exc:
            log.error('Worker failed delivery=%s claim_number=%s exception=%s',
                      claim.id, claim.claim_number, type(exc).__name__)
            if settle and self.circuit_breaker:
                self.circuit_breaker.inconclusive(claim.endpoint_id, 'worker_exception')
        else:
            if not settle:
                emit('result_discarded', delivery_id=claim.id, claim_number=claim.claim_number)
                return
            # On contention keep the completed call charged and retry only its SQL.
            # Shutdown gets a bounded final attempt instead of waiting out a lease.
            stopping = self.stop.is_set()
            state = queue_store.settle_result(self.conn, claim, result, self.settings, self.uniform,
                                              tries=queue_store.SETTLEMENT_TRIES if stopping else 1)
            if state == queue_store.BLOCKED and not stopping:
                self.deferred[future] = result
                return
            if self.circuit_breaker:
                if state in (None, queue_store.BLOCKED):
                    self.circuit_breaker.inconclusive(claim.endpoint_id, state or 'stale_settlement')
                else:
                    self.circuit_breaker.record(claim.endpoint_id, result.outcome)
        finally:
            # A failed COMMIT must not cause a second observation during shutdown.
            if future not in self.deferred:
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
        # Fresh completions go before last iteration's blocked counter releases.
        for future in sorted(self.pending, key=self.deferred.__contains__):
            if future.done():
                self._observe(future, settle=True)

        # Sweep even at capacity. Only this session can add leases between sweeps.
        queue_store.sweep(self.conn, self.settings, self.uniform, progress=self.sweep_state)
        if self.stop.is_set():
            return
        occupied = queue_store.live_leases(self.conn)
        # Count a local attempt once with its lease, and until observed even without it.
        for claim in self.pending.values():
            occupied[claim.id, claim.claim_number] = claim.tenant_id, claim.endpoint_id
        while not self.stop.is_set() and len(occupied) < self.settings.workers:
            claim = self.claim_next(occupied)
            # A stop after commit leaves an unsent lease for normal expiry and retry.
            if claim is None or self.stop.is_set():
                break
            try:
                self._submit(claim)
            except Exception as exc:
                self.submit_error = SchedulerError(
                    f'Submission failed delivery={claim.id} claim_number={claim.claim_number} '
                    f'exception={type(exc).__name__}. Lease left for recovery.')
                self.stop.set()
                break
            occupied[claim.id, claim.claim_number] = claim.tenant_id, claim.endpoint_id

    def run(self):
        try:
            while self.pending or not self.stop.is_set():
                self.step()
                # Deferred futures are already done. Waiting on them would busy-spin.
                running = self.pending.keys() - self.deferred.keys()
                timeout = min(self.settings.poll_interval, 0.02) if self.deferred else self.settings.poll_interval
                if running:
                    wait(running, timeout=timeout, return_when=FIRST_COMPLETED)
                elif self.deferred or not self.stop.is_set():
                    time.sleep(timeout)
        except BaseException:
            # A failed statement can leave the connection alive and still elected.
            # Relinquish the session before waiting on potentially slow HTTP calls.
            self.stop.set()
            self.conn.close()
            for future in list(self.pending):
                self._observe(future, settle=False)
            raise
        if self.submit_error:
            raise self.submit_error


def main():
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(message)s')
    logging.getLogger('httpx').setLevel(logging.WARNING)
    stop = ShutdownFlag()
    try:
        settings = load_settings()
        signing_keys = load_signing_keys()
        conn = open_scheduler(settings, stop, signing_keys=signing_keys)
        if conn is None:
            return
        with conn, make_client(settings.workers) as client:
            with ThreadPoolExecutor(max_workers=settings.workers) as executor:
                dispatcher = Dispatcher(conn, settings, executor,
                                        lambda claim: send_once(client, claim, signing_keys), stop)
                dispatcher.run()
    except Exception as exc:
        log.error('Dispatcher stopped: %s', exc if isinstance(exc, (SchedulerError, RosterError)) else type(exc).__name__)
        raise SystemExit(1) from None


if __name__ == '__main__':
    main()
