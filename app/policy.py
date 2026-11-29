"""Bounded outcomes and retry decisions; the caller supplies database time."""
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime


@dataclass(frozen=True)
class Outcome:
    kind: str
    category: str
    status: int | None = None
    retry_after: str | None = None


def http_outcome(status, retry_after=None):
    if not 100 <= status <= 599:
        return Outcome('terminal', 'invalid_http_status')
    if 200 <= status < 300:
        kind = 'success'
    elif status in (408, 429) or 500 <= status < 600:
        kind = 'transient'
    else:
        kind = 'terminal'
    # Never retain arbitrary response text or unbounded headers.
    hint = retry_after.strip() if retry_after and status in (429, 503) else None
    if hint and hint.isascii() and hint.isdigit():
        # Normalize leading zeroes; truncating a valid delta could retry too early.
        hint = hint.lstrip('0') or '0'
        if len(hint) > 20:
            hint = '99999999999999999999'  # Beyond any supported datetime horizon.
    elif hint and len(hint) > 128:
        hint = None
    return Outcome(kind, f'http_{status}', status, hint)


def retry_after_at(value, now):
    if not value:
        return now
    value = value.strip()
    if value.isascii() and value.isdigit():
        try:
            return now + timedelta(seconds=int(value))
        except OverflowError:
            return datetime.max.replace(tzinfo=timezone.utc)
    try:
        result = parsedate_to_datetime(value)
        # The obsolete HTTP asctime form omits a zone but still means GMT.
        if result.tzinfo is None:
            result = result.replace(tzinfo=timezone.utc)
        return max(now, result)
    except (ValueError, TypeError, OverflowError):
        pass
    return now


def decision(outcome, claim_number, deadline, now, settings, uniform=random.uniform):
    """Return (state, available_at, reason). A deadline limits starts, not success."""
    if outcome.kind == 'success':
        return 'succeeded', now, outcome.category
    if outcome.kind == 'terminal':
        return 'dead', now, outcome.category
    if claim_number >= settings.max_claims:
        return 'dead', now, 'attempt_limit'
    if now >= deadline:
        return 'dead', now, 'deadline'
    ceiling = min(settings.retry_cap, settings.retry_base * 2 ** (claim_number - 1))
    due = max(now + timedelta(seconds=uniform(0, ceiling)),
              retry_after_at(outcome.retry_after, now))
    if due >= deadline:
        return 'dead', now, 'retry_deadline'
    return 'ready', due, outcome.category
