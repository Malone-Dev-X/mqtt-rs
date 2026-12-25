"""Credentials and Last Will parameters on both Python clients.

Constructor parameters and username_pw_set/set_will permit connection to the
local broker using its allow-all authentication configuration.
"""

from __future__ import annotations

import pytest
import pyrs_mqtt

from conftest import BROKER_URI


def test_client_construct_with_username_password_will(broker: None) -> None:
    """Constructor credentials and Last Will permit engine initialization."""
    c = pyrs_mqtt.Client(
        BROKER_URI,
        client_id='py-enhance-will',
        username='user',
        password='pass',
        will=('will/topic', b'last-will', 1, False),
    )
    c.connect()
    c.disconnect()


def test_username_pw_set_and_set_will_methods(broker: None) -> None:
    """Set credentials and Last Will through methods before connecting."""
    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-enhance-methods')
    c.username_pw_set('user', 'pass')
    c.set_will('will/topic', b'pw', 1, True)
    c.connect()
    c.disconnect()


@pytest.mark.asyncio
async def test_async_client_construct_with_username_password_will(broker: None) -> None:
    """AsyncClient constructor credentials and Last Will permit initialization."""
    ac = pyrs_mqtt.AsyncClient(username='user', password='pass', will=('will/t', b'w', 0, False))
    await ac.connect(BROKER_URI, 'py-enhance-async')
    await ac.disconnect()
