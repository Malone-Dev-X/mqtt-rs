"""Per-client diagnostics keep language, exception categories, and MQTT data independent."""

from concurrent.futures import ThreadPoolExecutor
import asyncio
import ast
import inspect
from pathlib import Path
import sys
import threading
import uuid

import pytest
import pyrs_mqtt

from async_support import resolve
from conftest import BROKER_URI


def client(kind, language='en', **kwargs):
    if kind == 'sync':
        return pyrs_mqtt.Client(BROKER_URI, language=language, **kwargs)
    return pyrs_mqtt.AsyncClient(language=language, **kwargs)


async def connect(c, kind):
    if kind == 'sync':
        c.connect()
    else:
        await c.connect(BROKER_URI, f'i18n-{uuid.uuid4().hex}')


def is_chinese(text):
    return any('\u4e00' <= ch <= '\u9fff' for ch in text)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('language', ['en', 'zh-CN'])
async def test_language_is_read_only_and_controls_disconnected_errors(kind, language):
    c = client(kind, language)
    assert c.language == language
    with pytest.raises(AttributeError):
        c.language = 'en'
    for operation in [
        lambda: c.publish('topic', b'data'),
        lambda: c.publish_properties('topic', b'data', 1, False, []),
        lambda: c.subscribe('topic', {'qos': 1}),
        lambda: c.subscribe_many([('topic', {'qos': 1})]),
        lambda: c.unsubscribe('topic'),
    ]:
        with pytest.raises(ConnectionError) as error:
            await resolve(operation())
        assert is_chinese(str(error.value)) == (language == 'zh-CN')
    if kind == 'async':
        with pytest.raises(ConnectionError) as error:
            c.events()
        assert is_chinese(str(error.value)) == (language == 'zh-CN')


@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('language', ['en', 'zh-CN'])
@pytest.mark.parametrize('will', [('invalid/+', b'x', 0, False), ('topic', b'x', 3, False)])
def test_constructor_resolves_language_before_will_validation(kind, language, will):
    with pytest.raises(ValueError) as error:
        client(kind, language, will=will)
    assert is_chinese(str(error.value)) == (language == 'zh-CN')


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('language', ['en', 'zh-CN'])
async def test_protocol_will_and_subscription_validation_use_instance_language(kind, language):
    c = client(kind, language)
    for operation in [
        lambda: c.set_protocol_version('unsupported'),
        lambda: c.set_will('topic', b'x', 3, False),
        lambda: c.set_will('invalid/#', b'x', 0, False),
        lambda: c.subscribe('topic', {'qos': 3}),
        lambda: c.subscribe_many([('topic', {'qos': 3})]),
    ]:
        with pytest.raises(ValueError) as error:
            await resolve(operation())
        assert is_chinese(str(error.value)) == (language == 'zh-CN')


@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize(
    'alias,expected',
    [
        ('en-US', 'en'),
        ('en_GB.UTF-8', 'en'),
        ('C', 'en'),
        ('POSIX', 'en'),
        ('C.UTF-8', 'en'),
        ('zh', 'zh-CN'),
        ('zh_CN.UTF-8', 'zh-CN'),
        ('zh-Hans', 'zh-CN'),
        ('zh-Hans-CN', 'zh-CN'),
    ],
)
def test_language_aliases(kind, alias, expected):
    assert client(kind, alias).language == expected


@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('language', ['unsupported', 'zh-TW', 'zh-HK', 'zh-Hant'])
def test_unsupported_language_is_value_error_before_semantic_validation(kind, language):
    with pytest.raises(ValueError) as error:
        client(kind, language, will=('+', b'', 3, False))
    assert language in str(error.value)
    assert 'en' in str(error.value) and 'zh-CN' in str(error.value)


@pytest.mark.parametrize('kind', ['sync', 'async'])
def test_default_is_english_and_auto_excludes_cli_language(kind, monkeypatch):
    monkeypatch.setenv('MQTT_LANG', 'en')
    monkeypatch.setenv('LC_ALL', 'zh_CN.UTF-8')
    monkeypatch.delenv('LANGUAGE', raising=False)
    default = pyrs_mqtt.Client(BROKER_URI) if kind == 'sync' else pyrs_mqtt.AsyncClient()
    assert default.language == 'en'
    automatic = client(kind, 'auto')
    assert automatic.language == 'zh-CN'
    monkeypatch.setenv('LC_ALL', 'C')
    assert automatic.language == 'zh-CN'
    assert client(kind, 'auto').language == 'en'


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_simultaneous_clients_do_not_share_language(kind):
    clients = [client(kind, 'en'), client(kind, 'zh-CN')]
    if kind == 'sync':

        def failure(index):
            with pytest.raises(ConnectionError) as error:
                clients[index % 2].publish('unchanged/中文', b'\x00\xff')
            return is_chinese(str(error.value))

        with ThreadPoolExecutor(max_workers=8) as pool:
            assert list(pool.map(failure, range(64))) == [bool(i % 2) for i in range(64)]
    else:

        async def async_failure(index):
            with pytest.raises(ConnectionError) as error:
                await clients[index % 2].publish('unchanged/中文', b'\x00\xff')
            return is_chinese(str(error.value))

        results = await asyncio.gather(*(async_failure(index) for index in range(64)))
        assert results == [bool(i % 2) for i in range(64)]


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('language', ['en', 'zh-CN'])
async def test_log_context_and_arbitrary_callback_exceptions(kind, language):
    c = client(kind, language)
    logs = []
    c.set_on_log(lambda level, text: logs.append((level, text)))
    await resolve(c.disconnect())
    assert len(logs) == 1 and logs[0][0] == 'INFO'
    assert is_chinese(logs[0][1]) == (language == 'zh-CN')

    def callback(level, text):
        raise LookupError('user callback stays original')

    c.set_on_log(callback)
    await resolve(c.disconnect())  # Existing callback exceptions stay contained.


@pytest.mark.parametrize(
    'helper,args',
    [
        (pyrs_mqtt.publish.single, ('topic', b'payload')),
        (pyrs_mqtt.publish.multiple, ([('topic', b'payload', 0, False)],)),
    ],
)
def test_helpers_forward_language_before_connecting(helper, args):
    with pytest.raises(ValueError, match='unsupported'):
        helper(*args, language='unsupported')
    parameter = inspect.signature(helper).parameters['language']
    assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
    assert parameter.default == 'en'


def test_constructor_signatures_preserve_positional_arguments():
    for cls, positional in [(pyrs_mqtt.Client, [BROKER_URI] + [None] * 9), (pyrs_mqtt.AsyncClient, [None] * 7)]:
        assert cls(*positional).language == 'en'
        assert cls(*positional, language='zh-CN').language == 'zh-CN'
        with pytest.raises(TypeError):
            cls(*positional, 'zh-CN')
        # PyO3's abi3 class text signatures are unavailable on Python 3.9.
        if sys.version_info >= (3, 10):
            parameter = inspect.signature(cls).parameters['language']
            assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
            assert parameter.default == 'en'


def test_message_representation_and_data_are_not_localized():
    message = pyrs_mqtt.Message('中文/topic', b'\x00\xff', 2, True, [('key', '中文')])
    client('sync', 'zh-CN')
    assert message.topic == '中文/topic'
    assert bytes(message.payload) == b'\x00\xff'
    assert bytes(message.bytes()) == b'\x00\xff'
    assert message.qos == 2 and message.retain is True
    assert message.properties == [('key', '中文')]
    assert repr(message) == 'Message(topic="中文/topic", qos=2, retain=true, len=2)'


def test_stub_public_call_signatures_match_the_extension():
    tree = ast.parse((Path(__file__).parents[1] / 'pyrs_mqtt.pyi').read_text(encoding='utf-8'))
    runtime = {
        'Client': pyrs_mqtt.Client,
        'AsyncClient': pyrs_mqtt.AsyncClient,
        'Message': pyrs_mqtt.Message,
        'Events': pyrs_mqtt.Events,
        'publish': pyrs_mqtt.publish,
    }
    for definition in tree.body:
        if not isinstance(definition, ast.ClassDef) or definition.name not in runtime:
            continue
        obj = runtime[definition.name]
        for method in definition.body:
            if not isinstance(method, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            if any(
                isinstance(decorator, ast.Name) and decorator.id == 'property' for decorator in method.decorator_list
            ):
                assert isinstance(getattr(obj, method.name), property) or hasattr(getattr(obj, method.name), '__get__')
                continue
            target = obj if method.name == '__init__' else getattr(obj, method.name)
            if method.name == '__init__' and sys.version_info < (3, 10):
                # Constructor calls above cover compatibility; method signatures remain checked.
                continue
            actual = list(inspect.signature(target).parameters.values())
            if actual and actual[0].name == 'self':
                actual = actual[1:]
            positional = method.args.posonlyargs + method.args.args
            if positional and positional[0].arg == 'self':
                positional = positional[1:]
            assert [parameter.name for parameter in actual] == [
                argument.arg for argument in positional + method.args.kwonlyargs
            ]
            assert sum(parameter.kind is inspect.Parameter.KEYWORD_ONLY for parameter in actual) == len(
                method.args.kwonlyargs
            )
            stub_defaults = [ast.literal_eval(value) for value in method.args.defaults + method.args.kw_defaults]
            assert [
                parameter.default for parameter in actual if parameter.default is not inspect.Parameter.empty
            ] == stub_defaults


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('language', ['en', 'zh-CN'])
async def test_subscription_object_qos_is_validated_in_the_client(kind, language):
    class Options:
        qos = 3
        no_local = False
        retain_as_published = False
        retain_handling = 0
        subscription_id = None

    with pytest.raises(ValueError) as error:
        await resolve(client(kind, language).subscribe('topic', Options()))
    assert is_chinese(str(error.value)) == (language == 'zh-CN')


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('language', ['en', 'zh-CN'])
async def test_python_extraction_errors_keep_original_categories(kind, language):
    c = client(kind, language)
    with pytest.raises(OverflowError):
        await resolve(c.subscribe('topic', {'qos': 256}))
    with pytest.raises(OverflowError):
        await resolve(c.publish('topic', b'x', -1))
    with pytest.raises(TypeError):
        c.set_protocol_version(None)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('language', ['en', 'zh-CN'])
async def test_background_errors_keep_causes_and_log_language(broker, kind, language):
    c = client(kind, language, **({'client_id': f'i18n-{uuid.uuid4().hex}'} if kind == 'sync' else {}))
    connected = threading.Event()
    logs = []
    c.set_on_connect(connected.set)
    c.set_on_log(lambda level, text: logs.append((level, text)))
    try:
        await connect(c, kind)
        assert connected.wait(5)
        for operation, expected in [
            # Invalid QoS is a validation error; engine failures are RuntimeError.
            (lambda: c.publish('topic', b'payload', 3), ValueError),
            (lambda: c.publish('invalid/+', b'payload'), RuntimeError),
            (lambda: c.subscribe('bad/#/filter', {'qos': 1}), RuntimeError),
            (lambda: c.unsubscribe('bad/#/filter'), RuntimeError),
        ]:
            with pytest.raises(expected) as error:
                await resolve(operation())
            assert is_chinese(str(error.value)) == (language == 'zh-CN')
            if expected is RuntimeError:
                assert isinstance(error.value.__cause__, RuntimeError)
        assert logs and logs[0][0] == 'INFO'
        assert is_chinese(logs[0][1]) == (language == 'zh-CN')
    finally:
        await resolve(c.disconnect())


@pytest.mark.parametrize('language', ['en', 'zh-CN'])
@pytest.mark.parametrize(
    'helper,args',
    [
        (pyrs_mqtt.publish.single, ('topic', b'payload', 3)),
        (pyrs_mqtt.publish.multiple, ([('topic', b'payload', 3, False)],)),
    ],
)
def test_helper_background_errors_use_forwarded_language(broker, language, helper, args):
    with pytest.raises(RuntimeError) as error:
        helper(*args, broker=BROKER_URI, language=language)
    assert is_chinese(str(error.value)) == (language == 'zh-CN')
    assert isinstance(error.value.__cause__, RuntimeError)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
async def test_background_logs_of_simultaneous_clients_keep_originating_language(broker, kind):
    clients = [
        client(kind, tag, **({'client_id': f'i18n-{uuid.uuid4().hex}'} if kind == 'sync' else {}))
        for tag in ['en', 'zh-CN']
    ]
    logs = [[], []]
    ready = [threading.Event(), threading.Event()]
    try:
        for index, c in enumerate(clients):
            c.set_on_log(lambda level, text, index=index: logs[index].append((level, text)))
            c.set_on_connect(ready[index].set)
            await connect(c, kind)
        assert all(event.wait(5) for event in ready)
        for c in clients:
            await resolve(c.publish('unchanged/topic', b'\x00\xff'))
        assert all(logs)
        assert not is_chinese(logs[0][0][1])
        assert is_chinese(logs[1][0][1])
    finally:
        for c in clients:
            await resolve(c.disconnect())


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('language', ['en', 'zh-CN'])
async def test_runtime_errors_redact_dynamic_protocol_details(kind, language):
    credential = 'sample_' + uuid.uuid4().hex
    c = client(kind, language)
    ready = threading.Event()
    c.set_on_connect(ready.set)
    try:
        await connect(c, kind)
        assert ready.wait(5)
        with pytest.raises(RuntimeError) as caught:
            await resolve(c.publish(f'password={credential}/+', b'unchanged-payload'))
        error = caught.value
        assert is_chinese(str(error)) == (language == 'zh-CN')
        assert isinstance(error.__cause__, RuntimeError)
        while error is not None:
            assert credential not in str(error)
            assert 'REDACTED' in str(error)
            error = error.__cause__
    finally:
        await resolve(c.disconnect())
