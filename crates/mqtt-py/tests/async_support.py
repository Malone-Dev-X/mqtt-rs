"""Adaptive test helpers for exercising the sync and async Python facades."""

from __future__ import annotations

import asyncio
import inspect
import threading
from typing import Any

_local = threading.local()


async def resolve(value: Any) -> Any:
    """Await a coroutine result and pass synchronous values through."""
    if inspect.isawaitable(value):
        return await value
    return value


async def _invoke(fn, args, kwargs):
    return await resolve(fn(*args, **kwargs))


def run_call(fn, *args, **kwargs) -> Any:
    """Call a sync/async method from synchronous callback or worker-thread tests."""
    loop = getattr(_local, 'loop', None)
    if loop is None or loop.is_closed():
        loop = asyncio.new_event_loop()
        _local.loop = loop
    return loop.run_until_complete(_invoke(fn, args, kwargs))
