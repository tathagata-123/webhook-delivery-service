import json
from dataclasses import replace
from uuid import UUID

import pytest

from app.circuit_breaker import Circuit, CircuitBreaker, health
from app.policy import Outcome, http_outcome
from app.settings import Settings, load_settings


class Clock:
    now = 100.0

    def __call__(self):
        return self.now


@pytest.mark.parametrize('status', [100, 204, 299, 301, 400, 408, 429, 500, 503, 599, 999])
def test_http_health_reuses_policy(status):
    expected = 'failure' if status in (408, 429) or 500 <= status <= 599 else 'healthy'
    assert health(http_outcome(status)) == ('neutral' if status == 999 else expected)


@pytest.mark.parametrize('category,expected', [
    ('connection_error', 'failure'), ('connection_interrupted', 'failure'), ('timeout', 'failure'),
    ('missing_secret', 'neutral'), ('invalid_destination', 'neutral'), ('tls_certificate', 'neutral'),
    ('lease_expired', 'neutral'), ('unexpected_local_error', 'neutral')])
def test_non_http_health(category, expected):
    assert health(Outcome('transient', category)) == expected


def test_transitions_independence_and_transition_logs(capsys):
    clock = Clock()
    breaker = CircuitBreaker(2, 30, clock)
    alpha, beta = UUID(int=1), UUID(int=2)
    assert Circuit() == Circuit('CLOSED', 0, 0)
    assert breaker.blocked_endpoints({}) == set()
    breaker.submitted(alpha)
    breaker.record(alpha, http_outcome(503))
    circuit = breaker.circuits[alpha]
    assert (circuit.state, circuit.failures) == ('CLOSED', 1)
    breaker.record(alpha, Outcome('terminal', 'tls_certificate'))
    assert circuit.failures == 1
    breaker.record(alpha, http_outcome(400))
    assert circuit.failures == 0
    for _ in range(2):
        breaker.record(alpha, http_outcome(503))
    assert (circuit.state, circuit.failures, circuit.cooldown_until) == ('OPEN', 2, 130)
    breaker.record(beta, http_outcome(503))
    assert breaker.circuits[beta].state == 'CLOSED'
    for outcome in (http_outcome(204), http_outcome(503)):
        breaker.record(alpha, outcome)  # Already-running requests are ignored.
    assert circuit.failures == 2 and circuit.cooldown_until == 130
    clock.now = 129.9
    assert breaker.blocked_endpoints({}) == {alpha}
    clock.now = 130
    assert breaker.blocked_endpoints({alpha: 1}) == {alpha}
    assert breaker.blocked_endpoints({}) == set() and circuit.state == 'OPEN'
    breaker.submitted(alpha)
    assert breaker.blocked_endpoints({}) == {alpha} and circuit.state == 'HALF_OPEN'
    breaker.record(alpha, http_outcome(503))
    assert (circuit.state, circuit.failures, circuit.cooldown_until) == ('OPEN', 3, 160)
    clock.now = 160
    breaker.submitted(alpha)
    breaker.record(alpha, http_outcome(400))  # Terminal delivery, responsive endpoint.
    assert circuit == Circuit()
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [e['event'] for e in events] == ['circuit_opened', 'circuit_probe_started',
        'circuit_reopened', 'circuit_probe_started', 'circuit_closed']
    assert events[0].items() >= {'endpoint_id': str(alpha), 'previous_state': 'CLOSED',
        'new_state': 'OPEN', 'reason': 'failure_threshold', 'failure_count': 2}.items()


@pytest.mark.parametrize('reason', ['neutral_outcome', 'stale_settlement', 'worker_exception'])
def test_inconclusive_probe_reopens_without_changing_failure_count(reason):
    clock = Clock()
    breaker = CircuitBreaker(1, 30, clock)
    endpoint = UUID(int=1)
    breaker.record(endpoint, http_outcome(503))
    clock.now += 30
    breaker.submitted(endpoint)
    if reason == 'neutral_outcome':
        breaker.record(endpoint, Outcome('terminal', 'missing_secret'))
    else:
        breaker.inconclusive(endpoint, reason)
    assert breaker.circuits[endpoint] == Circuit('OPEN', 1, 160)
    breaker.inconclusive(endpoint, reason)
    assert breaker.circuits[endpoint].cooldown_until == 160


@pytest.mark.parametrize('name,values', [
    ('circuit_breaker_enabled', ['false', 1, None]),
    ('circuit_breaker_failure_threshold', [0, -1, 1001, 1.5, True, float('inf'), float('nan')]),
    ('circuit_breaker_cooldown_seconds', [0, -1, 3601, True, '30', 10 ** 1000, float('inf'), float('nan')])])
def test_settings_bounds(name, values):
    settings = Settings('', (), (), '')
    assert not settings.circuit_breaker_enabled
    assert settings.circuit_breaker_failure_threshold == 5
    assert settings.circuit_breaker_cooldown_seconds == 30
    for value in values:
        with pytest.raises(ValueError, match='circuit_breaker'):
            replace(settings, **{name: value})


def test_environment_settings(monkeypatch):
    for name in ('ENABLED', 'FAILURE_THRESHOLD', 'COOLDOWN_SECONDS'):
        monkeypatch.delenv('CIRCUIT_BREAKER_' + name, raising=False)
    assert not load_settings().circuit_breaker_enabled
    monkeypatch.setenv('CIRCUIT_BREAKER_ENABLED', 'TrUe')
    monkeypatch.setenv('CIRCUIT_BREAKER_FAILURE_THRESHOLD', '2')
    monkeypatch.setenv('CIRCUIT_BREAKER_COOLDOWN_SECONDS', '0.5')
    settings = load_settings()
    assert settings.circuit_breaker_enabled and settings.circuit_breaker_failure_threshold == 2
    assert settings.circuit_breaker_cooldown_seconds == 0.5
    monkeypatch.setenv('CIRCUIT_BREAKER_ENABLED', 'false')
    assert not load_settings().circuit_breaker_enabled
    for name, values in [('ENABLED', ['yes', '1', '']), ('FAILURE_THRESHOLD', ['0', '-1', '1.5', '1001', 'nan']),
                         ('COOLDOWN_SECONDS', ['0', '-1', 'nan', 'inf', '3601'])]:
        with monkeypatch.context() as patch:
            for value in values:
                patch.setenv('CIRCUIT_BREAKER_' + name, value)
                with pytest.raises(ValueError):
                    load_settings()
