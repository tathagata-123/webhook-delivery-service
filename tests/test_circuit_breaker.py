import json
from uuid import UUID

import pytest

from app import metrics
from app.circuit_breaker import Circuit, CircuitBreaker
from app.policy import http_outcome
from app.settings import load_settings
from tests.helpers import Clock


def test_failures_are_consecutive_per_endpoint_and_late_results_do_not_move_cooldown(capsys):
    assert metrics.flush()
    capsys.readouterr()
    clock = Clock()
    breaker = CircuitBreaker(2, 30, clock)
    alpha, beta = UUID(int=1), UUID(int=2)
    breaker.record(alpha, http_outcome(503))
    breaker.record(alpha, http_outcome(101))
    assert breaker.circuits[alpha].failures == 1
    breaker.record(alpha, http_outcome(400))
    assert breaker.circuits[alpha] == Circuit()
    for _ in range(2):
        breaker.record(alpha, http_outcome(503))
    breaker.record(beta, http_outcome(503))
    clock.now = 129.9
    for status in (204, 503):
        breaker.record(alpha, http_outcome(status))
    breaker.inconclusive(alpha, 'worker_exception')
    assert breaker.circuits[alpha] == Circuit('OPEN', 2, 130)
    assert breaker.blocked_endpoints({}) == {alpha}
    clock.now = 130
    assert breaker.blocked_endpoints({alpha: 1}) == {alpha}
    assert not breaker.blocked_endpoints({})
    breaker.submitted(alpha)
    breaker.record(alpha, http_outcome(503))
    clock.now = 160
    breaker.submitted(alpha)
    breaker.record(alpha, http_outcome(400))
    assert breaker.circuits[alpha] == Circuit()
    assert metrics.flush()
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [e['monotonic_s'] for e in events] == [100, 130, 130, 160, 160]
    assert [e['event'] for e in events] == ['circuit_opened', 'circuit_probe_started',
        'circuit_reopened', 'circuit_probe_started', 'circuit_closed']
    assert events[0].items() >= {'endpoint_id': str(alpha), 'previous_state': 'CLOSED',
        'new_state': 'OPEN', 'reason': 'failure_threshold', 'failure_count': 2}.items()


def test_circuit_settings(monkeypatch):
    monkeypatch.setenv('CIRCUIT_BREAKER_ENABLED', 'true')
    monkeypatch.setenv('CIRCUIT_BREAKER_FAILURE_THRESHOLD', '2')
    monkeypatch.setenv('CIRCUIT_BREAKER_COOLDOWN_SECONDS', '0.5')
    settings = load_settings('unused')
    assert settings.circuit_breaker_enabled and settings.circuit_breaker_failure_threshold == 2
    assert settings.circuit_breaker_cooldown_seconds == 0.5
    monkeypatch.setenv('CIRCUIT_BREAKER_COOLDOWN_SECONDS', 'nan')
    with pytest.raises(ValueError, match='cooldown'):
        load_settings('unused')
