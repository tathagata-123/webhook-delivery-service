"""A bounded synchronous pool. Each operation explicitly opens its transaction."""
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from app.settings import Settings


def make_pool(settings: Settings) -> ConnectionPool:
    options = (f'-c timezone=UTC -c default_transaction_isolation=read\\ committed '
               f'-c lock_timeout={settings.lock_timeout_ms} '
               f'-c statement_timeout={settings.statement_timeout_ms} '
               '-c idle_in_transaction_session_timeout=5000')
    return ConnectionPool(
        settings.database_url, min_size=1, max_size=settings.pool_size,
        timeout=settings.pool_timeout, max_waiting=settings.concurrency,
        kwargs={'autocommit': True, 'row_factory': dict_row,
                'connect_timeout': 3, 'options': options},
        open=False,
    )
