"""Trusted configuration; credentials identify tenants, never request fields."""
import json
import os
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID


@dataclass(frozen=True, repr=False)
class Settings:
    database_url: str
    tenants: tuple
    pool_size: int = 4
    pool_timeout: float = 0.5
    lock_timeout_ms: int = 500
    statement_timeout_ms: int = 3000
    global_cap: int = 2000
    max_payload: int = 65536
    concurrency: int = 16
    body_timeout: float = 5.0
    delivery_lifetime: int = 600
    workers: int = 8
    tenant_concurrency: int = 4
    endpoint_concurrency: int = 2
    lease_seconds: float = 30
    max_claims: int = 5
    retry_base: float = 1
    retry_cap: float = 60
    poll_interval: float = 0.1
    sweep_limit: int = 100
    scheduling_policy: str = 'fifo'
    circuit_breaker_enabled: bool = False
    circuit_breaker_failure_threshold: int = 5
    circuit_breaker_cooldown_seconds: float = 30
    tenant_soft_concurrency: int | None = None
    endpoint_soft_concurrency: int | None = None

    def __post_init__(self):
        if type(self.circuit_breaker_enabled) is not bool:
            raise ValueError('circuit_breaker_enabled must be a Boolean')
        for name in ('workers', 'tenant_concurrency', 'endpoint_concurrency', 'circuit_breaker_failure_threshold'):
            if type(getattr(self, name)) is not int:
                raise ValueError(name + ' must be an integer')
        bounds = {'circuit_breaker_failure_threshold': 1000, 'circuit_breaker_cooldown_seconds': 3600,
                  'workers': 128, 'tenant_concurrency': 128, 'endpoint_concurrency': 128,
                  'max_claims': 100, 'sweep_limit': 1000, 'lease_seconds': 3600,
                  'poll_interval': 10, 'delivery_lifetime': 604800,
                  'global_cap': 1000000, 'pool_size': 128, 'pool_timeout': 60,
                  'concurrency': 256, 'body_timeout': 60, 'max_payload': 65536,
                  'lock_timeout_ms': 60000, 'statement_timeout_ms': 60000}
        for name, maximum in bounds.items():
            value = getattr(self, name)
            if type(value) not in (int, float) or not 0 < value <= maximum:
                raise ValueError(name + ' outside supported range')
        if not 0 <= self.retry_base <= self.retry_cap <= 3600:
            raise ValueError('Retry delays outside supported range')
        if self.scheduling_policy not in ('fifo', 'fair'):
            raise ValueError('SCHEDULING_POLICY must be fifo or fair')
        for name, soft, hard in (
            ('tenant_soft_concurrency', self.tenant_soft_concurrency, self.tenant_concurrency),
            ('endpoint_soft_concurrency', self.endpoint_soft_concurrency, self.endpoint_concurrency),
        ):
            if soft is None:
                continue
            if type(soft) is not int or not 1 <= soft <= hard:
                raise ValueError(f'{name} must be an integer between 1 and {hard}')
            if soft < hard and self.scheduling_policy != 'fair':
                raise ValueError('Borrowing requires SCHEDULING_POLICY=fair')
        if len(self.tenants) > 128:
            raise ValueError('Provision at most 128 tenants')


class RosterError(ValueError):
    """Public startup diagnostics. Never include key material or tenant details."""


def validate_signing_keys(keys, tenant_ids=None):
    if not isinstance(keys, dict) or not keys:
        raise RosterError('Expected a nonempty tenant signing-key map')
    try:
        for tenant, key in keys.items():
            if (not isinstance(tenant, str) or str(UUID(tenant)) != tenant
                    or not isinstance(key, str) or not key.encode('utf-8')):
                raise ValueError
        required = {str(UUID(tenant)) for tenant in tenant_ids} if tenant_ids is not None else None
    except (ValueError, TypeError, AttributeError):
        raise RosterError('Invalid tenant UUID or signing key') from None
    if required is not None and keys.keys() != required:
        raise RosterError('Signing keys do not match the configured tenant roster')


def validate_db_roster(conn, settings):
    """Compare the fixed roster on the same connection that competes for leadership."""
    expected = {UUID(t['id']) for t in settings.tenants}
    installed = {row['id'] for row in conn.execute('SELECT id FROM tenants LIMIT %s', (len(expected) + 1,))}
    if installed != expected:
        raise RosterError('Database tenants do not match the configured tenant roster')


def load_signing_keys():
    keys = json.loads(Path(os.environ['SIGNING_PATH']).read_text())
    validate_signing_keys(keys)
    return keys


def load_settings(database_url=None) -> Settings:
    config = json.loads(Path(os.environ['CONFIG_PATH']).read_text())
    if not config['tenants']:
        raise ValueError('Provision at least one tenant')
    if config.get('local_demo') and os.environ.get('LOCAL_DEMO') != '1':
        raise ValueError('Demo credentials require LOCAL_DEMO=1')
    tenant_ids = set()
    hashes = set()
    for tenant in config['tenants']:
        for name, default, minimum, maximum in (
                ('token_rate', 10, 0.001, 100000), ('token_burst', 20, 1, 100000),
                ('backlog_cap', 500, 1, 1000000), ('endpoint_cap', 8, 1, 8)):
            value = tenant.setdefault(name, default)
            if type(value) not in (int, float) or not minimum <= value <= maximum:
                raise ValueError('Invalid tenant ' + name)
            if name.endswith('_cap') and type(value) is not int:
                raise ValueError('Caps must be integers')
        tenant_id = UUID(tenant['id'])
        if tenant_id in tenant_ids or tenant['credential_hash'] in hashes:
            raise ValueError('Tenant IDs and all credentials must be distinct')
        tenant_ids.add(tenant_id)
        hashes.add(tenant['credential_hash'])
    enabled = os.environ.get('CIRCUIT_BREAKER_ENABLED', 'false').strip().lower()
    if enabled not in ('true', 'false'):
        raise ValueError('CIRCUIT_BREAKER_ENABLED must be true or false')
    overrides = {'circuit_breaker_enabled': enabled == 'true'}
    for cast, names in (
        (int, ('workers', 'tenant_concurrency', 'endpoint_concurrency', 'global_cap',
               'tenant_soft_concurrency', 'endpoint_soft_concurrency',
               'delivery_lifetime', 'max_claims', 'sweep_limit', 'circuit_breaker_failure_threshold')),
        (float, ('lease_seconds', 'retry_base', 'retry_cap', 'poll_interval', 'circuit_breaker_cooldown_seconds')),
        (str, ('scheduling_policy',)),
    ):
        for name in names:
            if name.upper() in os.environ:
                overrides[name] = cast(os.environ[name.upper()])
    if database_url is None:
        database_url = os.environ['DATABASE_URL']
    return Settings(database_url, tuple(config['tenants']), **overrides)
