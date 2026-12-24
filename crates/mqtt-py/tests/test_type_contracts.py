"""Compare shipped Python declarations with the installed extension's behavior."""

from pathlib import Path
import __future__
import types
from typing import get_type_hints

import pytest
import pyrs_mqtt


@pytest.fixture(scope='module')
def stub():
    path = Path(__file__).resolve().parents[1] / 'pyrs_mqtt.pyi'
    module = types.ModuleType('mqtt_stub_contract')
    code = compile(path.read_text(encoding='utf-8'), str(path), 'exec', flags=__future__.annotations.compiler_flag)
    exec(code, module.__dict__)
    return module


@pytest.mark.parametrize('name', ['topic', 'payload', 'qos', 'retain', 'properties'])
def test_message_fields_are_typed_as_readonly_properties(stub, name):
    message = pyrs_mqtt.Message('types/topic', b'\x00\xff', properties=[('key', 'value')])
    with pytest.raises(AttributeError):
        setattr(message, name, getattr(message, name))
    declaration = vars(stub.Message).get(name)
    assert isinstance(declaration, property), f'{name} is declared writable'
    assert declaration.fset is None
    declared = get_type_hints(declaration.fget, stub.__dict__, stub.__dict__)['return']
    assert (getattr(declared, '__origin__', None) or declared) is type(getattr(message, name))


def test_payload_method_return_type_matches_runtime_bytes(stub):
    message = pyrs_mqtt.Message('types/topic', b'\x00\xff')
    assert message.bytes() == b'\x00\xff'
    assert get_type_hints(stub.Message.bytes, stub.__dict__, stub.__dict__)['return'] is type(message.bytes())


@pytest.mark.parametrize(
    'name', ['client_id', 'session_expiry_interval', 'receive_maximum', 'max_packet_size', 'topic_alias_max']
)
def test_client_configuration_getters_are_typed_readonly(stub, name):
    client = pyrs_mqtt.Client('mqtt://localhost')
    with pytest.raises(AttributeError):
        setattr(client, name, None)
    assert isinstance(vars(stub.Client).get(name), property), f'{name} is declared writable'


def test_subscription_options_allow_runtime_defaults(stub):
    assert not stub.SubscribeOptions.__required_keys__, 'runtime accepts an empty options mapping'
    assert stub.SubscribeOptions.__optional_keys__ == {
        'qos',
        'no_local',
        'retain_as_published',
        'retain_handling',
        'subscription_id',
    }


@pytest.mark.parametrize('qos', [3, 255])
def test_message_rejects_invalid_qos(qos):
    with pytest.raises(ValueError):
        pyrs_mqtt.Message('types/topic', b'data', qos=qos)


@pytest.mark.parametrize('kind', ['sync', 'async'])
def test_ca_only_tls_configuration_from_the_guide(kind):
    ca = (Path(__file__).parent / 'certs/ca.crt').read_bytes()
    client = pyrs_mqtt.Client('mqtts://localhost') if kind == 'sync' else pyrs_mqtt.AsyncClient()
    client.tls_set(ca_pem=ca)
