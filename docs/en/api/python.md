---
title: "Python API"
description: "Python API reference for pyrs_mqtt: Client, AsyncClient, Events, Message, SubscribeOptions, publish helpers, and error semantics."
tags:
  - docs
status: new
---

## Python API

The signatures below are read from `crates/mqtt-py/pyrs_mqtt.pyi` at build time.
The wheel ships the same public typing surface as `pyrs_mqtt/__init__.pyi`.
English and Chinese share one qualified symbol inventory and one signature source.
Descriptions here are maintained separately from canonical English runtime docstrings.

### Connection and waiting semantics

`Client.connect()` blocks and `await AsyncClient.connect(...)` awaits background
runtime/engine initialization, not necessarily a successful broker CONNACK. Use
`on_connect` to observe successful network connection. `connect_timeout` limits the
initialization result wait, not the total network handshake duration.

`AsyncClient` I/O methods are native asyncio coroutines:
`await client.connect(...)`, `publish()`, `publish_properties()`, `subscribe()`,
`subscribe_many()`, `unsubscribe()`, and `disconnect()`. Configuration, callback
accessors, read-only properties, and `events()` remain synchronous. The synchronous
`Client` remains the blocking facade with Paho-style loop methods.

Subscriptions and unsubscriptions wait for matching successful SUBACK and UNSUBACK,
respectively; rejection, connection loss, malformed reason counts, or a 10-second
acknowledgment wait timeout raises. MQTT 5 No Subscription Existed also succeeds.
The background pump continues receiving messages during either wait.
`await events.next()` waits until a message arrives, a background disconnect yields
an empty `Message`, or the stream closes (`None`). `async for message in events`
yields the same events and ends cleanly when the stream closes; breaking the loop
does not close the stream. Cancelling or timing out a pending `next()` does not
discard queued events, and awaiting never blocks the asyncio event loop.

`await AsyncClient.publish()` / `publish_properties()` and blocking `Client.publish()`
return acceptance status: 0 online or 1 queued offline. They do not wait for acknowledgment. `on_publish(Message)` runs on the
background event path after a successful QoS 0 write, QoS 1 PUBACK, or QoS 2 PUBCOMP;
PUBREC alone and rejected publications never report success. The callback preserves
the original topic, payload, QoS, retain flag, and User Properties. Duplicate ACKs
produce no duplicate callback. Received messages use `on_message` or `Events`.

QoS 1/2 publications accepted during reconnect enter a bounded offline queue;
QoS 0 is not queued offline. Pending exchanges and unsent messages survive network
disconnects within the running client. Session Present resumes packet IDs/phases;
without it, pending application messages start new exchanges and may duplicate a
delivery from the old session. Client process restarts lose this memory-only state
unless `persistence_path` is configured; that optional store also restores saved
subscriptions when Session Present is false, rejects corrupt/foreign/concurrent
stores across processes with an OS file lock before network access, and never stores
passwords. Clean-session reconnect does not restore subscriptions without local persistence.

MQTT 5 commands using a capability disabled by CONNACK raise `RuntimeError` with
the standard reason name and the client's language, without closing the connection.
Maximum QoS limits publications only; unavailable retain, wildcard/shared
subscriptions or subscription identifiers reject their respective use.
UNSUBSCRIBE remains available. If a later connection becomes incompatible with an
already accepted QoS 1/2 publication, the message waits in order, still charging
its queue budget, until a compatible reconnect. There is no success callback while
it waits; PUBREL/PUBCOMP can still finish an exchange already in its final phase.

Subscription identifiers must be integers in `1..=268_435_455`. An omitted dictionary
key or `None` means no identifier. Both dictionaries and option objects propagate
`TypeError` for incompatible values and `OverflowError` for integers outside `u32`;
other out-of-range identifiers raise `RuntimeError` before sending SUBSCRIBE.

Online QoS 1/2 acceptance is limited to 10,000 held publications and 64 MiB of
data, including topic and dynamic properties, until completion. Overflow raises
without reporting acceptance. Each Python event queue and background callback
queue holds at most 256 queued items and 64 MiB; overflow closes the engine.
Background callbacks execute serially on a separate native worker and may call
client commands. One executing callback is outside the queued budget.

`disconnect()` (and `await AsyncClient.disconnect()`) waits up to three seconds for
network and driver shutdown, wakes `loop_forever()` and closes the event stream after
queued events are consumed. The same client can connect again after shutdown. Pending
background callbacks are discarded; an executing callback cannot be cancelled and may
retain its worker until it returns. Explicit disconnect callbacks run after driver
completion, so their own execution time is controlled by the application.

Cancelling a pending publish/subscribe/unsubscribe await raises `asyncio.CancelledError`
(or `asyncio.TimeoutError` from `asyncio.wait_for`) without recalling an MQTT packet
already submitted; the connection remains usable. Cancelling `connect()` stops the
attempted background driver and allows a later connect. Cancelling `disconnect()` does
not stop shutdown; a later `disconnect()` awaits its completion.

`publish.single()` and `publish.multiple()` wait for the successful QoS 0 write,
QoS 1 PUBACK or QoS 2 PUBCOMP before disconnecting. Their `connect_timeout`
parameter bounds the complete connect-and-publish wait (default ten seconds);
rejection, disconnection or timeout raises instead of reporting success.

`Message.payload` and `Message.bytes()` return `bytes`; `Message` fields are
read-only. `Message` accepts QoS 0, 1 or 2. `Client.client_id`, `session_expiry_interval`,
`receive_maximum`, `max_packet_size` and `topic_alias_max` are read-only.
All `SubscribeOptions` dictionary keys are optional. Both clients accept
`tls_set(ca_pem=...)` for CA-only TLS; `cert_pem` and `key_pem` default to `None`.

`subscribe_many()` validates argument extraction and QoS before sending the batch.
Engine failures return `False` for the affected filter. `on_subscribe` reports requested QoS.
Retain Handling accepts 0, 1 or 2. Shared subscriptions reject No Local.
`await Events.next()` yields an empty `Message` on background disconnect. Connection and
publication completion use callbacks. Closing the channel returns `None`; `async for`
raises no error at closure and simply finishes iteration.

### MQTT 5 enhanced authentication

Before connecting, call `set_enhanced_auth(method: str, factory: Callable[[], Any]) -> None`
synchronously on `Client` or `AsyncClient`. A second call replaces the configuration.
A non-callable factory raises `TypeError`. For every connection attempt (including
reconnects) and each new reauthentication exchange, `factory()` must return a fresh
object with these synchronous methods:

- `initial_data() -> bytes`: supply CONNECT or AUTH Reauthenticate data. `b""` is valid.
- `respond(challenge: bytes) -> bytes`: answer each validated challenge, if any.
- `finish(data: bytes) -> None`: verify CONNACK or AUTH Success data (`b""` if absent).
  Raise on failure; the return value is ignored.

The factory and callbacks run on the background engine thread. Return quickly and
never re-enter the same client. Exceptions, non-`bytes` responses and data over
65,535 bytes cause a generic authentication failure. Errors, cause chains and logs
omit callback exceptions, challenges, responses and proofs.

`Client.reauthenticate()` blocks with the GIL released. `await AsyncClient.reauthenticate()`
keeps the event loop free. Both return `None` on success. Cancelling the coroutine
or timing out with `asyncio.wait_for` stops waiting; sent packets remain in effect.
The engine has a separate [10-second exchange deadline](../guides/auth-tls.md).
An absent connection or closed command channel raises localized `ConnectionError`.
A full queue or engine failure raises localized `RuntimeError`; engine errors retain
their sanitized cause chain.

### Language and error boundaries

Constructors and one-shot helpers accept keyword-only `language="en"`.
`"zh-CN"` selects Chinese; `"auto"` explicitly opts into environment/platform
discovery. Read-only `client.language` is the resolved immutable tag. Each
client's background commands/callback logs use that snapshot. Known codec,
session, transport, TLS, and protocol reasons are localized by Rust variant.
`RuntimeError`/`ConnectionError` classification and generated `__cause__` order
remain unchanged. Dynamic diagnostic values and every generated cause message
are credential-sanitized; dependency/system wording remains untranslated. The
original Rust source chain is retained until exception conversion. Python/PyO3
conversion errors and arbitrary user callback exceptions keep their existing
behavior. Topics, payload bytes, properties, and credentials used by the client
are unchanged. Enhanced-authentication callback internals remain private.
See [localization](localization.md).

### Public symbols

<!-- API:PYTHON -->
