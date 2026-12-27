"""Public Python API, manually synchronized with the Rust bindings.

Clients use a background Tokio runtime. The synchronous Client releases Python
while waiting; AsyncClient I/O methods and Events.next() are native asyncio
awaitables without to_thread wrappers. Build with maturin build or install with
pip install .
"""

import builtins
import os
from typing import Any, Callable, Literal, Optional, Protocol, Tuple, TypedDict, Union

class Message:
    """MQTT message carrying topic, payload bytes, QoS, retained flag, and User Properties."""

    @property
    def topic(self) -> str:
        """Validated MQTT topic name; application data is never translated."""
        ...
    @property
    def payload(self) -> builtins.bytes:
        """Original payload bytes, preserved without localization."""
        ...
    @property
    def qos(self) -> int:
        """Quality of Service: 0 at most once, 1 at least once, 2 exactly once."""
        ...
    @property
    def retain(self) -> bool:
        """Whether the publication was retained; an empty retained payload deletes it."""
        ...
    @property
    def properties(self) -> list[Tuple[str, str]]:
        """MQTT 5 User Property `(key, value)` pairs, preserved as application values."""
        ...
    def __init__(
        self,
        topic: str,
        payload: builtins.bytes,
        qos: int = 0,
        retain: bool = False,
        properties: Optional[list[Tuple[str, str]]] = None,
    ) -> None:
        """Construct a message with QoS 0, 1, or 2; invalid QoS values raise `ValueError`."""
        ...
    def __repr__(self) -> str:
        """Return a diagnostic representation; message values are not localized."""
        ...
    def bytes(self) -> builtins.bytes:
        """Return the unchanged payload as bytes."""
        ...

class SubscribeOptions(TypedDict, total=False):
    """Optional MQTT 5 subscription options. QoS accepts only 0, 1, or 2."""

    qos: int
    no_local: bool
    retain_as_published: bool
    retain_handling: int
    subscription_id: Optional[int]

class _OptionAttributes(Protocol):
    """Structural type for subscription options exposed as read-only attributes.

    All five attributes are required; option dictionaries are also accepted.
    """

    @property
    def qos(self) -> int:
        """Attribute form of `SubscribeOptions.qos`."""
        ...
    @property
    def no_local(self) -> bool:
        """Attribute form of `SubscribeOptions.no_local`."""
        ...
    @property
    def retain_as_published(self) -> bool:
        """Attribute form of `SubscribeOptions.retain_as_published`."""
        ...
    @property
    def retain_handling(self) -> int:
        """Attribute form of `SubscribeOptions.retain_handling`."""
        ...
    @property
    def subscription_id(self) -> Optional[int]:
        """Attribute form of `SubscribeOptions.subscription_id`."""
        ...

_Options = Union[SubscribeOptions, _OptionAttributes]

class Client:
    """Blocking MQTT client with a background event pump.

    Keyword-only language defaults to en. Supported tags are en and zh-CN;
    aliases include regional English, zh, zh_CN.UTF-8, and zh-Hans. Bare zh
    selects Simplified Chinese; Traditional Chinese tags are unsupported.
    C, POSIX, and C.UTF-8 select English. auto snapshots standard locale
    environment variables and the platform locale, excluding MQTT_LANG.
    The resolved language is immutable and controls diagnostics and on_log text.

    Configure MQTT 5 capabilities, credentials, TLS, and the Last Will before
    connecting. Set callbacks with the set_on_* methods. Callbacks run serially
    on a background worker; those triggered by an explicit disconnect() run on
    the caller's thread, and callback exceptions go to sys.unraisablehook.
    Enhanced authentication runs on the engine thread and hides callback errors. Example::

        c = Client("mqtt://127.0.0.1:1883", client_id="py-1", language="zh-CN")
        c.set_on_message(lambda message: print(message.topic, message.payload))
        c.connect()
        c.subscribe("sensors/+", {"qos": 1})
        c.publish("sensors/1", b"22.5", qos=1)
    """

    @property
    def client_id(self) -> Optional[str]:
        """Client identifier selected at construction; never localized."""
        ...
    @property
    def session_expiry_interval(self) -> Optional[int]:
        """Optional MQTT 5 Session Expiry Interval in seconds; None omits the property."""
        ...
    @property
    def receive_maximum(self) -> Optional[int]:
        """Local MQTT 5 Receive Maximum; None uses the engine default."""
        ...
    @property
    def max_packet_size(self) -> Optional[int]:
        """Local receive limit in complete packet bytes; None uses the engine default."""
        ...
    @property
    def topic_alias_max(self) -> Optional[int]:
        """Local MQTT 5 Topic Alias Maximum; None omits the property."""
        ...
    def __init__(
        self,
        uri: str,
        client_id: Optional[str] = None,
        keep_alive: Optional[int] = None,
        session_expiry_interval: Optional[int] = None,
        receive_maximum: Optional[int] = None,
        max_packet_size: Optional[int] = None,
        topic_alias_max: Optional[int] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        will: Optional[Tuple[str, bytes, int, bool]] = None,
        *,
        language: str = 'en',
        clean_start: Optional[bool] = None,
        persistence_path: Optional[Union[str, os.PathLike[str]]] = None,
    ) -> None:
        """Construct without connecting; `language`, `clean_start`, and `persistence_path` are keyword-only and validated before use."""
        ...
    @property
    def language(self) -> str:
        """Read-only resolved tag: en or zh-CN, snapshotted during construction."""
        ...
    def connect(self) -> None:
        """Initialize the background engine; on_connect confirms the network handshake."""
        ...
    def set_enhanced_auth(self, method: str, factory: Callable[[], Any]) -> None:
        """Configure MQTT 5 enhanced authentication before connecting.

        Each connection attempt and reauthentication calls `factory()` for a fresh session
        with `initial_data() -> bytes`, `respond(challenge: bytes) -> bytes` and `finish(data: bytes) -> None`.
        Return promptly on the engine thread and never reenter this client. Raise to reject
        the final proof. Errors hide callback details and authentication data.
        """
        ...
    def username_pw_set(self, username: str, password: Optional[str]) -> None:
        """Set authentication credentials before connecting."""
        ...
    def set_will(self, topic: str, payload: bytes, qos: int, retain: bool) -> None:
        """Set the Last Will before connecting; reject invalid topics or QoS."""
        ...
    def set_protocol_version(self, version: str) -> None:
        """Select 3/3.1, 4/3.1.1, or 5/5.0 before connecting."""
        ...
    def on_message(self) -> Optional[Callable[[Message], None]]:
        """Return the message callback."""
        ...
    def on_connect(self) -> Optional[Callable[[], None]]:
        """Return the connection callback."""
        ...
    def on_publish(self) -> Optional[Callable[[Message], None]]:
        """Return the publish callback."""
        ...
    def on_subscribe(self) -> Optional[Callable[[str, int], None]]:
        """Return the subscription callback."""
        ...
    def on_disconnect(self) -> Optional[Callable[[], None]]:
        """Return the disconnection callback."""
        ...
    def on_log(self) -> Optional[Callable[[str, str], None]]:
        """Return the log callback."""
        ...
    def set_on_message(self, cb: Optional[Callable[[Message], None]]) -> None:
        """Set the message callback (one Message argument)."""
        ...
    def set_on_connect(self, cb: Optional[Callable[[], None]]) -> None:
        """Set the connection callback (no arguments)."""
        ...
    def set_on_publish(self, cb: Optional[Callable[[Message], None]]) -> None:
        """Set the background completion callback: QoS 0 write, QoS 1 PUBACK, QoS 2 PUBCOMP."""
        ...
    def set_on_subscribe(self, cb: Optional[Callable[[str, int], None]]) -> None:
        """Set the callback for successful SUBACK (filter and QoS arguments)."""
        ...
    def set_on_disconnect(self, cb: Optional[Callable[[], None]]) -> None:
        """Set the disconnection callback (no arguments)."""
        ...
    def set_on_log(self, cb: Optional[Callable[[str, str], None]]) -> None:
        """Set the log callback (invariant level and localized text arguments)."""
        ...
    def set_connect_timeout(self, timeout: Optional[int]) -> None:
        """Set engine initialization timeout in seconds; None waits indefinitely."""
        ...
    def reconnect_delay_set(self, min_delay: int, max_delay: int) -> None:
        """Set initial and maximum reconnect delays in milliseconds."""
        ...
    def tls_set(
        self, ca_pem: Optional[bytes] = None, cert_pem: Optional[bytes] = None, key_pem: Optional[bytes] = None
    ) -> None:
        """Set optional TLS CA, client certificate, and private key PEM bytes."""
        ...
    def publish(self, topic: str, payload: bytes, qos: int = 0, retain: bool = False) -> Literal[0, 1]:
        """Accept a publication: 0 online or 1 queued offline; completion uses on_publish."""
        ...
    def publish_properties(
        self, topic: str, payload: bytes, qos: int, retain: bool, properties: list[Tuple[str, str]]
    ) -> Literal[0, 1]:
        """Publish with explicit MQTT 5 User Properties."""
        ...
    def subscribe(self, filter: str, options: _Options) -> None:
        """Subscribe to a filter with MQTT 5 options; wait for the matching successful SUBACK."""
        ...
    def subscribe_many(self, filters: list[Tuple[str, _Options]]) -> list[bool]:
        """Subscribe to multiple filters; extraction and QoS errors raise before submission, and engine failures return False per filter."""
        ...
    def unsubscribe(self, filter: str) -> None:
        """Wait for successful UNSUBACK; rejection, disconnect, or a ten-second wait timeout raises."""
        ...
    def reauthenticate(self) -> None:
        """Release Python while waiting for MQTT 5 reauthentication with a ten-second exchange deadline.

        A missing or closed command channel raises `ConnectionError`; engine failures raise `RuntimeError`.
        """
        ...
    def disconnect(self) -> None:
        """Wait for network/driver shutdown and wake loop_forever."""
        ...
    def loop_start(self) -> None:
        """Compatibility no-op: connect already starts the background event pump."""
        ...
    def loop_forever(self) -> None:
        """Release Python and block until disconnection."""
        ...
    def __enter__(self) -> 'Client':
        """Enter the client context manager and return the client."""
        ...
    def __exit__(self, _exc_type: Optional[object], _exc_val: Optional[object], _exc_tb: Optional[object]) -> None:
        """Disconnect and leave the client context manager."""
        ...

class Events:
    """Asynchronous event stream created by AsyncClient.events().

    It is not directly constructible. Await next() or consume it with
    async for; cancelling a pending wait does not discard queued events.
    """

    async def next(self) -> Optional[Message]:
        """Wait for an event, returning None when the engine channel closes.

        A background disconnect yields an empty Message. Connect and publish use callbacks.
        """
        ...
    def __aiter__(self) -> 'Events':
        """Return this asynchronous iterator."""
        ...
    async def __anext__(self) -> Message:
        """Await the next event; raise StopAsyncIteration after the channel closes."""
        ...

class AsyncClient:
    """Background MQTT engine with native asyncio awaitables and an event stream.

    Connection and I/O methods are coroutines; configuration, callback
    accessors, properties, and events() remain synchronous. Keyword-only
    language has the same choices, English default, immutable snapshot, and
    automatic discovery rules as Client.language. Arbitrary callback exceptions
    and interpreter conversion errors are not translated. Enhanced authentication
    runs on the engine thread and hides callback errors.
    """

    def __init__(
        self,
        session_expiry_interval: Optional[int] = None,
        receive_maximum: Optional[int] = None,
        max_packet_size: Optional[int] = None,
        topic_alias_max: Optional[int] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        will: Optional[Tuple[str, bytes, int, bool]] = None,
        *,
        language: str = 'en',
        clean_start: Optional[bool] = None,
        persistence_path: Optional[Union[str, os.PathLike[str]]] = None,
    ) -> None:
        """Construct without connecting; `language`, `clean_start`, and `persistence_path` are keyword-only and validated before use."""
        ...
    @property
    def language(self) -> str:
        """Read-only resolved tag: en or zh-CN, snapshotted during construction."""
        ...
    async def connect(self, uri: str, client_id: Optional[str]) -> None:
        """Await background engine initialization; on_connect confirms the network handshake."""
        ...
    def set_enhanced_auth(self, method: str, factory: Callable[[], Any]) -> None:
        """Configure MQTT 5 enhanced authentication before connecting.

        Each connection attempt and reauthentication calls `factory()` for a fresh session
        with `initial_data() -> bytes`, `respond(challenge: bytes) -> bytes` and `finish(data: bytes) -> None`.
        Return promptly on the engine thread and never reenter this client. Raise to reject
        the final proof. Errors hide callback details and authentication data.
        """
        ...
    def username_pw_set(self, username: str, password: Optional[str]) -> None:
        """Set authentication credentials before connecting."""
        ...
    def set_will(self, topic: str, payload: bytes, qos: int, retain: bool) -> None:
        """Set the Last Will before connecting; reject invalid topics or QoS."""
        ...
    def set_protocol_version(self, version: str) -> None:
        """Select 3/3.1, 4/3.1.1, or 5/5.0 before connecting."""
        ...
    def on_connect(self) -> Optional[Callable[[], None]]:
        """Return the connection callback."""
        ...
    def on_publish(self) -> Optional[Callable[[Message], None]]:
        """Return the publish callback."""
        ...
    def on_subscribe(self) -> Optional[Callable[[str, int], None]]:
        """Return the subscription callback."""
        ...
    def on_disconnect(self) -> Optional[Callable[[], None]]:
        """Return the disconnection callback."""
        ...
    def on_log(self) -> Optional[Callable[[str, str], None]]:
        """Return the log callback."""
        ...
    def set_on_connect(self, cb: Optional[Callable[[], None]]) -> None:
        """Set the connection callback (no arguments)."""
        ...
    def set_on_publish(self, cb: Optional[Callable[[Message], None]]) -> None:
        """Set the background completion callback: QoS 0 write, QoS 1 PUBACK, QoS 2 PUBCOMP."""
        ...
    def set_on_subscribe(self, cb: Optional[Callable[[str, int], None]]) -> None:
        """Set the callback for successful SUBACK (filter and QoS arguments)."""
        ...
    def set_on_disconnect(self, cb: Optional[Callable[[], None]]) -> None:
        """Set the disconnection callback (no arguments)."""
        ...
    def set_on_log(self, cb: Optional[Callable[[str, str], None]]) -> None:
        """Set the log callback (invariant level and localized text arguments)."""
        ...
    def set_connect_timeout(self, timeout: Optional[int]) -> None:
        """Set engine initialization timeout in seconds; None waits indefinitely."""
        ...
    def reconnect_delay_set(self, min_delay: int, max_delay: int) -> None:
        """Set initial and maximum reconnect delays in milliseconds."""
        ...
    def tls_set(
        self, ca_pem: Optional[bytes] = None, cert_pem: Optional[bytes] = None, key_pem: Optional[bytes] = None
    ) -> None:
        """Set optional TLS CA, client certificate, and private key PEM bytes."""
        ...
    async def publish(self, topic: str, payload: bytes, qos: int = 0, retain: bool = False) -> Literal[0, 1]:
        """Await command acceptance: 0 online or 1 queued offline; completion uses on_publish."""
        ...
    async def publish_properties(
        self, topic: str, payload: bytes, qos: int, retain: bool, properties: list[Tuple[str, str]]
    ) -> Literal[0, 1]:
        """Await publication with explicit MQTT 5 User Properties."""
        ...
    async def subscribe(self, filter: str, options: _Options) -> None:
        """Await subscription and the matching successful SUBACK."""
        ...
    async def subscribe_many(self, filters: list[Tuple[str, _Options]]) -> list[bool]:
        """Await a batch of subscriptions; extraction and QoS errors raise before submission, and engine failures return False per filter."""
        ...
    async def unsubscribe(self, filter: str) -> None:
        """Await successful UNSUBACK; rejection, disconnect, or a ten-second wait timeout raises."""
        ...
    async def reauthenticate(self) -> None:
        """Await MQTT 5 reauthentication with a ten-second exchange deadline. Cancellation only stops waiting.

        A missing or closed command channel raises `ConnectionError`; engine failures raise `RuntimeError`.
        """
        ...
    async def disconnect(self) -> None:
        """Await shutdown (up to three seconds), close the event stream, and invoke disconnect callbacks."""
        ...
    def events(self) -> Events:
        """Take the asynchronous event stream once; a second call on a live client raises RuntimeError."""
        ...

class _PublishNamespace:
    """Namespace of the runtime `pyrs_mqtt.publish` module."""

    @staticmethod
    def single(
        topic: str,
        payload: bytes,
        qos: int = 0,
        retain: bool = False,
        broker: str = 'mqtt://127.0.0.1:1883',
        connect_timeout: Optional[int] = None,
        *,
        language: str = 'en',
    ) -> None:
        """Wait for connection and one QoS completion within connect_timeout (default 10s)."""
        ...

    @staticmethod
    def multiple(
        messages: list[Tuple[str, bytes, int, bool]],
        broker: str = 'mqtt://127.0.0.1:1883',
        connect_timeout: Optional[int] = None,
        *,
        language: str = 'en',
    ) -> None:
        """Wait for connection and ordered QoS completions within connect_timeout (default 10s)."""
        ...

publish: _PublishNamespace

__all__ = ['Client', 'AsyncClient', 'Events', 'Message', 'publish', 'SubscribeOptions']
