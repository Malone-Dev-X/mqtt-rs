"""Diagnostic quoting and delimiters cannot expose credential suffixes."""

import threading
import uuid

import pytest
import pyrs_mqtt

from async_support import resolve
from conftest import BROKER_URI


@pytest.fixture(params=['sync', 'async'])
def kind(request):
    return request.param


@pytest.fixture(params=['en', 'zh-CN'])
def language(request):
    return request.param


@pytest.fixture
def client(kind, language):
    if kind == 'sync':
        return pyrs_mqtt.Client(BROKER_URI, language=language)
    return pyrs_mqtt.AsyncClient(language=language)


@pytest.fixture(params=['quoted-key', 'quoted-value', 'authorization', 'uri-query'])
def diagnostic_input(request):
    first, last = 'alpha_' + uuid.uuid4().hex, 'omega_' + uuid.uuid4().hex
    details = {
        'quoted-key': f'{{"password":"{first} {last}"}}',
        'quoted-value': f'password="{first} {last}"',
        'authorization': f'Authorization: Digest username=alice, response={first},{last}',
        'uri-query': f'wss://host/mqtt?token={first},{last}&mode=safe',
    }
    return details[request.param] + '/+', (first, last)


def assert_redacted(error, fragments, language):
    text = str(error)
    assert any('\u4e00' <= character <= '\u9fff' for character in text) == (language == 'zh-CN')
    while error is not None:
        text = str(error)
        assert all(fragment not in text for fragment in fragments), text
        assert 'REDACTED' in text, text
        error = error.__cause__


def test_will_validation_redacts_escaped_and_delimited_credentials(client, kind, language, diagnostic_input):
    topic, fragments = diagnostic_input
    with pytest.raises(ValueError) as caught:
        client.set_will(topic, b'unchanged-payload', 0, False)
    assert_redacted(caught.value, fragments, language)
    kwargs = {'language': language, 'will': (topic, b'unchanged-payload', 0, False)}
    with pytest.raises(ValueError) as caught:
        if kind == 'sync':
            pyrs_mqtt.Client(BROKER_URI, **kwargs)
        else:
            pyrs_mqtt.AsyncClient(**kwargs)
    assert_redacted(caught.value, fragments, language)


@pytest.mark.asyncio
async def test_runtime_causes_redact_escaped_and_delimited_credentials(broker, client, kind, language, diagnostic_input):
    topic, fragments = diagnostic_input
    ready = threading.Event()
    client.set_on_connect(ready.set)
    try:
        await resolve(client.connect() if kind == 'sync' else client.connect(BROKER_URI, f'redaction-{uuid.uuid4().hex}'))
        assert ready.wait(5)
        with pytest.raises(RuntimeError) as caught:
            await resolve(client.publish(topic, b'unchanged-payload'))
        assert isinstance(caught.value.__cause__, RuntimeError)
        assert_redacted(caught.value, fragments, language)
    finally:
        await resolve(client.disconnect())
