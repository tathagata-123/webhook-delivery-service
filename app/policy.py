"""Delivery and endpoint policy. The caller supplies database time."""
import random
from dataclasses import dataclass
from datetime import timedelta
from typing import NamedTuple


class Rule(NamedTuple):
    delivery: str
    health: str


SUCCESS = Rule('succeeded', 'healthy')
REJECTED = Rule('dead', 'healthy')
TRANSIENT = Rule('retry', 'failure')
INCONCLUSIVE = Rule('retry', 'neutral')
UNSUPPORTED = Rule('dead', 'neutral')


@dataclass(frozen=True)
class Outcome:
    rule: Rule
    reason: str
    status: int | None = None


def http_outcome(status):
    if not isinstance(status, int) or not 200 <= status <= 599:
        return Outcome(UNSUPPORTED, 'unsupported_http_status')
    if status < 300:
        rule = SUCCESS
    elif status in (408, 429) or status >= 500:
        rule = TRANSIENT
    else:
        rule = REJECTED
    return Outcome(rule, f'http_{status}', status)


def decision(outcome, claim_number, deadline, now, settings, uniform=random.uniform):
    """Return (state, available_at, reason). A deadline limits starts, not success."""
    if outcome.rule.delivery != 'retry':
        return outcome.rule.delivery, now, outcome.reason
    if claim_number >= settings.max_claims:
        return 'dead', now, 'attempt_limit'
    if now >= deadline:
        return 'dead', now, 'deadline'
    ceiling = min(settings.retry_cap, settings.retry_base * 2 ** (claim_number - 1))
    due = now + timedelta(seconds=uniform(0, ceiling))
    if due >= deadline:
        return 'dead', now, 'retry_deadline'
    return 'ready', due, outcome.reason
