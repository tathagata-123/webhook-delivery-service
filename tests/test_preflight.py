"""Invalid tenant deployments must fail before consuming delivery claims."""
import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event
from unittest.mock import Mock
from uuid import uuid4

import pytest

from app import dispatcher
from app.settings import RosterError, validate_signing_keys
from receiver.app import create_app as create_receiver
from scripts.bootstrap import insert_tenants
from tests.helpers import accept, counts, delivery


def test_incomplete_signing_map_stops_dispatcher_before_connect(
        service, monkeypatch, tmp_path, caplog):
    target = accept(service, tenant='beta')
    key_file = tmp_path / 'signing.json'
    key_file.write_text(json.dumps({service.alpha: 'private-test-key'}))
    connect = Mock(side_effect=AssertionError('must not enter election'))
    with monkeypatch.context() as patch:
        patch.setenv('SIGNING_PATH', str(key_file))
        patch.setenv('DATABASE_URL', service.settings.database_url)
        patch.setattr(dispatcher, 'ShutdownFlag', Event)
        patch.setattr(dispatcher.psycopg, 'connect', connect)
        with pytest.raises(SystemExit) as failure:
            dispatcher.main()
    assert failure.value.code == 1 and not connect.called
    assert 'private-test-key' not in caplog.text
    assert delivery(service, target)['claim_count'] == 0 and counts(service)['attempts'] == 0


@pytest.mark.parametrize('keys', [[], {}, {'abc': 'key'}, {str(uuid4()): ''}, {str(uuid4()): '\ud800'}])
def test_malformed_signing_keys_are_rejected(keys):
    with pytest.raises(RosterError):
        validate_signing_keys(keys)


def test_receiver_can_check_public_ids_without_sender_config(monkeypatch):
    alpha, beta = str(uuid4()), str(uuid4())
    monkeypatch.delenv('CONFIG_PATH', raising=False)
    monkeypatch.delenv('RECEIVER_TENANT_IDS', raising=False)
    create_receiver({alpha: 'a'}, 'standalone')
    monkeypatch.setenv('RECEIVER_TENANT_IDS', f'{alpha},{beta}')
    with pytest.raises(RosterError, match='Signing keys'):
        create_receiver({alpha: 'a'}, 'demo')
    create_receiver({alpha: 'a', beta: 'b'}, 'demo')


@pytest.mark.parametrize('extra', [False, True])
def test_wrong_database_roster_stops_election(service, settings, extra):
    target = accept(service, tenant='beta')
    tenants = settings.tenants + ({'id': str(uuid4())},) if extra else settings.tenants[:1]
    with pytest.raises(RosterError, match='Database tenants'):
        dispatcher.open_scheduler(replace(settings, tenants=tenants),
                                  signing_keys={t['id']: 'test-key' for t in tenants})
    assert delivery(service, target)['claim_count'] == 0
    with dispatcher.open_scheduler(settings):
        pass  # No session kept the advisory lock.


def test_standby_rechecks_database_after_wait(service, settings, monkeypatch):
    keys = {service.alpha: 'a', service.beta: 'b'}
    stop, waiting = Event(), Event()
    with ThreadPoolExecutor(1) as pool:
        try:
            with dispatcher.open_scheduler(settings, signing_keys=keys):
                monkeypatch.setattr(dispatcher, 'emit', lambda event, **fields:
                                    waiting.set() if event == 'scheduler_waiting' else None)
                standby = pool.submit(dispatcher.open_scheduler, settings, stop, signing_keys=keys)
                assert waiting.wait(3)
                insert_tenants(service.conn, [dict(settings.tenants[0], id=str(uuid4()), name='new')])
            with pytest.raises(RosterError, match='Database tenants'):
                standby.result(timeout=3)
        finally:
            stop.set()
    with dispatcher.open_scheduler(settings):
        pass  # Validation failure after takeover closed the newly promoted session.


def test_election_probe_is_independent_of_api_readiness(service, settings):
    assert service.client.get('/readyz').status_code == 200
    missing = service.client.get('/dispatcherz')
    assert missing.status_code == 503 and missing.json()['detail'] == 'no_elected_dispatcher'
    with dispatcher.open_scheduler(settings):
        assert service.client.get('/dispatcherz').json() == {'status': 'elected'}
    # The probe itself must never hold a session lock on a pooled connection.
    assert service.client.get('/dispatcherz').status_code == 503
