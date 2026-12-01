"""Process-local endpoint health. Only the scheduler thread owns these records."""
import time
from dataclasses import dataclass
from uuid import UUID

from app.metrics import emit
from app.policy import Outcome


def health(outcome: Outcome):
    """Responsiveness is separate from retry eligibility or delivery success."""
    if outcome.status is not None and 100 <= outcome.status <= 599:
        if outcome.kind == 'transient':
            return 'failure'  # Existing policy: 408, 429, 5xx.
        if outcome.kind in ('success', 'terminal'):
            return 'healthy'  # Includes terminal HTTP 400 and redirects.
    if outcome.category in ('connection_error', 'connection_interrupted', 'timeout'):
        return 'failure'
    # Configuration/TLS errors, lease expiry and unknown local outcomes are neutral.
    return 'neutral'


@dataclass
class Circuit:
    state: str = 'CLOSED'
    failures: int = 0
    cooldown_until: float = 0


class CircuitBreaker:
    def __init__(self, threshold, cooldown, clock=time.monotonic):
        self.threshold = threshold
        self.cooldown = cooldown
        self.clock = clock
        self.circuits: dict[UUID, Circuit] = {}  # Absent endpoints are CLOSED.

    def blocked_endpoints(self, in_flight):
        now = self.clock()
        blocked = set()
        for endpoint, circuit in self.circuits.items():
            if circuit.state == 'HALF_OPEN':
                blocked.add(endpoint)
            elif circuit.state == 'OPEN':
                if now < circuit.cooldown_until or in_flight.get(endpoint, 0) > 0:
                    blocked.add(endpoint)
        return blocked  # Expiry alone never changes state or starts a probe.

    def submitted(self, endpoint):
        """Called after successful submission, following the eligibility check."""
        circuit = self.circuits.get(endpoint)
        if circuit is not None and circuit.state == 'OPEN':
            self._transition(endpoint, circuit, 'HALF_OPEN', 'circuit_probe_started', 'probe_submitted')

    def record(self, endpoint, outcome):
        """Call only after an accepted, committed settlement."""
        circuit = self.circuits.setdefault(endpoint, Circuit())
        if circuit.state == 'OPEN':
            return  # Old requests may finish, but cannot change an open circuit.
        signal = health(outcome)
        if signal == 'healthy':
            circuit.failures = 0
            if circuit.state == 'HALF_OPEN':
                self._transition(endpoint, circuit, 'CLOSED', 'circuit_closed', 'healthy_response')
        elif signal == 'failure':
            circuit.failures += 1
            if circuit.state == 'HALF_OPEN':
                self._transition(endpoint, circuit, 'OPEN', 'circuit_reopened', 'qualifying_failure')
            elif circuit.failures >= self.threshold:
                self._transition(endpoint, circuit, 'OPEN', 'circuit_opened', 'failure_threshold')
        else:
            self.inconclusive(endpoint, 'neutral_outcome')

    def inconclusive(self, endpoint, reason):
        # Drain-before-probe plus one HALF_OPEN future makes a probe ID unnecessary.
        circuit = self.circuits.get(endpoint)
        if circuit is not None and circuit.state == 'HALF_OPEN':
            self._transition(endpoint, circuit, 'OPEN', 'circuit_reopened', reason)

    def _transition(self, endpoint, circuit, state, event, reason):
        previous = circuit.state
        circuit.state = state
        circuit.cooldown_until = self.clock() + self.cooldown if state == 'OPEN' else 0
        emit(event, endpoint_id=endpoint, previous_state=previous, new_state=state,
             reason=reason, failure_count=circuit.failures)
