"""Exercise MQTT 5 authentication on real client connections."""

from __future__ import annotations

import asyncio
import threading
import traceback

import pyrs_mqtt
import pytest
from auth_peer import CHALLENGES, FINAL, INITIAL, METHOD, auth_peer
from conftest import BROKER_URI


class Exchange:
    def __init__(self, failure: str = '') -> None:
        self.failure = failure
        self.thread = threading.get_ident()
        self.challenges: list[bytes] = []
        self.finished = threading.Event()

    def initial_data(self) -> bytes:
        return INITIAL

    def respond(self, challenge: bytes) -> bytes:
        assert isinstance(challenge, bytes)
        self.challenges.append(challenge)
        if self.failure == 'exception':
            raise ValueError('private-callback-message')
        if self.failure == 'type':
            return 'private-callback-message'  # ty: ignore[invalid-explicit-return]
        if self.failure == 'length':
            return b'x' * 65536
        return challenge[::-1]

    def finish(self, data: bytes) -> None:
        assert isinstance(data, bytes) and data == FINAL
        assert self.challenges == list(CHALLENGES)
        if self.failure == 'finish':
            raise ValueError('private-callback-message')
        self.finished.set()


def configure(client: pyrs_mqtt.Client | pyrs_mqtt.AsyncClient, failure: str = '') -> list[Exchange]:
    sessions: list[Exchange] = []

    def factory() -> Exchange:
        session = Exchange(failure if sessions else '')
        sessions.append(session)
        return session

    client.set_protocol_version('5')
    client.set_connect_timeout(3)
    client.set_enhanced_auth(METHOD, factory)
    return sessions


def connect_sync(client: pyrs_mqtt.Client) -> None:
    ready = threading.Event()
    client.set_on_connect(ready.set)
    client.connect()
    assert ready.wait(3)


def test_sync_exchange() -> None:
    with auth_peer() as (uri, _):
        client = pyrs_mqtt.Client(uri, 'auth-sync')
        sessions = configure(client)
        connect_sync(client)
        try:
            assert client.reauthenticate() is None
            assert len(sessions) == 2
            assert all(s.finished.is_set() and s.thread != threading.get_ident() for s in sessions)
        finally:
            client.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize('cancel', [True, False])
async def test_async_exchange(cancel: bool) -> None:
    client = pyrs_mqtt.AsyncClient(language='en')
    sessions = configure(client)
    ready = threading.Event()
    client.set_on_connect(ready.set)
    with auth_peer('concurrent') as (uri, received):
        await client.connect(uri, 'auth-async')
        try:
            assert await asyncio.to_thread(ready.wait, 3)
            task = asyncio.create_task(client.reauthenticate())
            assert await asyncio.to_thread(received.wait, 3)
            with pytest.raises(RuntimeError, match='progress'):
                await asyncio.wait_for(client.reauthenticate(), 2)
            if cancel:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            assert await asyncio.wait_for(client.publish('auth/live', b'during-auth'), 2) == 0
            if not cancel:
                assert await asyncio.wait_for(task, 3) is None
            assert len(sessions) == 2 and sessions[0].finished.is_set()
            assert await asyncio.to_thread(sessions[1].finished.wait, 3)
            assert await client.publish('auth/live', b'after-auth') == 0
        finally:
            await client.disconnect()


@pytest.mark.parametrize('failure', ['exception', 'type', 'length', 'finish'])
def test_reauthentication_failure_is_redacted(failure: str) -> None:
    with auth_peer('success' if failure == 'finish' else 'response-error') as (uri, _):
        client = pyrs_mqtt.Client(uri, 'auth-error', language='en')
        configure(client, failure)
        connect_sync(client)
        try:
            with pytest.raises(RuntimeError, match=r'(?i)auth') as error:
                client.reauthenticate()
            assert 'private-callback-message' not in ''.join(traceback.format_exception(error.type, error.value, None))
        finally:
            client.disconnect()


@pytest.mark.asyncio
async def test_async_initial_callback_failure() -> None:
    client = pyrs_mqtt.AsyncClient()
    configure(client)
    session = Exchange('exception')
    client.set_enhanced_auth(METHOD, lambda: session)
    messages: list[str] = []
    connected = threading.Event()
    client.set_on_log(lambda _level, message: messages.append(message))
    client.set_on_connect(connected.set)
    with auth_peer('initial-error') as (uri, closed):
        await client.connect(uri, 'auth-initial-error')
        try:
            assert await asyncio.to_thread(closed.wait, 3)
            assert session.challenges == [CHALLENGES[0]] and not connected.is_set()
        finally:
            await client.disconnect()
        assert 'private-callback-message' not in ''.join(messages)


@pytest.mark.parametrize(('mode', 'language', 'pattern'), [('reject', 'zh-CN', '拒绝'), ('timeout', 'en', 'timed out')])
def test_reauthentication_peer_failure(mode: str, language: str, pattern: str) -> None:
    with auth_peer(mode) as (uri, _):
        client = pyrs_mqtt.Client(uri, 'auth-rejected', language=language)
        configure(client)
        connect_sync(client)
        try:
            with pytest.raises(RuntimeError, match=pattern):
                client.reauthenticate()
        finally:
            client.disconnect()


@pytest.mark.asyncio
async def test_reauthentication_preconditions(broker: None) -> None:
    client = pyrs_mqtt.AsyncClient(language='zh-CN')
    with pytest.raises(TypeError):
        client.set_enhanced_auth(METHOD, None)  # ty: ignore[invalid-argument-type]
    with pytest.raises(ConnectionError):
        await client.reauthenticate()
    ready = threading.Event()
    client.set_on_connect(ready.set)
    await client.connect(BROKER_URI, 'auth-unconfigured')
    try:
        assert await asyncio.to_thread(ready.wait, 3)
        with pytest.raises(RuntimeError, match='认证'):
            await client.reauthenticate()
        assert await client.publish('auth/live', b'still-connected') == 0
    finally:
        await client.disconnect()
