event-dispatcher
================

[![Test](https://github.com/vaamb/event-dispatcher/actions/workflows/test.yml/badge.svg)](https://github.com/vaamb/event-dispatcher/actions/workflows/test.yml)
[![Quality control](https://github.com/vaamb/event-dispatcher/actions/workflows/qc.yml/badge.svg)](https://github.com/vaamb/event-dispatcher/actions/workflows/qc.yml)
[![Latest tag](https://img.shields.io/github/v/tag/vaamb/event-dispatcher?label=version)](https://github.com/vaamb/event-dispatcher/tags)
![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

A broker-agnostic, Socket.IO-inspired event dispatcher for Python 3.11+.
Supports both synchronous and asynchronous usage, with pluggable backends
for in-memory, Redis, RabbitMQ (via Kombu or aio-pika), and any custom broker.

Used as the inter-process communication layer in the
[gaia-ouranos](https://github.com/vaamb/gaia-ouranos) ecosystem.

---

Features
--------

- **Sync and async parity** — `Dispatcher` and `AsyncDispatcher` share the same
  API; pick the one that matches your runtime
- **Broker-agnostic** — swap backends without changing application code
- **Namespaces and rooms** — independent pub/sub channels with targeted or
  broadcast delivery
- **Decorator and class-based handlers** — register handlers with
  `@dispatcher.on("event")` or by subclassing `EventHandler`
- **Session management** — per-identifier session data via a context manager
- **Background jobs** — run functions in threads or tasks managed by the dispatcher
- **Reconnection** — exponential backoff reconnection with configurable retry
- **Custom serialization** — uses `orjson` when available, falls back to `json`;
  handles `datetime`, `uuid`, and namedtuples out of the box

---

Backends
--------

| Class                      | Backend                               | Type  |
|----------------------------|---------------------------------------|-------|
| `InMemoryDispatcher`       | In-process queue                      | Sync  |
| `AsyncInMemoryDispatcher`  | In-process queue                      | Async |
| `RedisDispatcher`          | Redis pub/sub                         | Sync  |
| `AsyncRedisDispatcher`     | Redis pub/sub                         | Async |
| `KombuDispatcher`          | RabbitMQ / Redis / others (via Kombu) | Sync  |
| `AsyncAMQPDispatcher`      | RabbitMQ (via aio-pika)               | Async |

---

Quick start
-----------

**Decorator-based handlers:**

```python
import asyncio

from dispatcher import AsyncInMemoryDispatcher

dispatcher = AsyncInMemoryDispatcher()

@dispatcher.on("temperature_update")
async def on_temperature(data):
    print(f"Temperature: {data['value']} °C")

async def main():
    # By default, `start()` blocks until the dispatcher stops
    await dispatcher.start(block=False)
    # Let it subscribe: events sent before that are lost, even if `emit()`
    # returns `True`
    await asyncio.sleep(0.1)

    await dispatcher.emit("temperature_update", data={"value": 22.5})

    # Keep running until the dispatcher stops
    await dispatcher.wait()

asyncio.run(main())
```

**Class-based handlers:**

```python
import asyncio

from dispatcher import AsyncEventHandler, AsyncInMemoryDispatcher

class MyHandler(AsyncEventHandler):
    async def on_temperature_update(self, data):
        print(f"Temperature: {data['value']} °C")

dispatcher = AsyncInMemoryDispatcher()
handler = MyHandler()
dispatcher.register_event_handler(handler)

async def main():
    await dispatcher.start(block=False)
    await asyncio.sleep(0.1)

    await dispatcher.emit("temperature_update", data={"value": 22.5})

    await dispatcher.wait()

asyncio.run(main())
```

**Limitation: async handlers must be `async def` functions.** An `AsyncDispatcher`
also accepts regular functions, but it does not await what they return. A lambda
returning a coroutine, or an object with an `async def __call__`, is called but its
body never runs:

```python
# Doesn't work: the coroutine is never awaited
dispatcher.on("temperature_update", lambda data: on_temperature(data))

# Works
@dispatcher.on("temperature_update")
async def handler(data):
    await on_temperature(data)
```

**Get the sender address:**

```python
@dispatcher.on("double")
async def handler(sid, data):
    await dispatcher.emit("doubled", data=data*2, to=sid)
```

**Namespaces and rooms:**

```python
# Send to all subscribers in the namespace
await dispatcher.emit("event", data={"key": "value"})

# Send to a specific room only
await dispatcher.emit("event", data={"key": "value"}, room="room-name")

# Send to a specific dispatcher only
await dispatcher.emit("event", data={"key": "value"}, to=remote_sid)
```

**Session management:**

```python
async with dispatcher.session(identifier) as session:
    session["key"] = "value"
```

**Limitation: datetimes are sent differently without `orjson`.** They always arrive
as ISO 8601 strings, but the `json` fallback converts them to UTC, drops the
microseconds, and takes a datetime without a timezone as the sender's local time.
`orjson` sends them as they are. Use timezone-aware datetimes to always send the
right moment:

```python
from datetime import datetime, timezone

await dispatcher.emit("event", data={"timestamp": datetime.now(timezone.utc)})
```

---

Installation
------------

```bash
pip install event-dispatcher
pip3 install git+https://github.com/vaamb/event-dispatcher.git@0.10.0
```

Optional backend dependencies:

```bash
pip install redis          # RedisDispatcher / AsyncRedisDispatcher
pip install kombu          # KombuDispatcher
pip install aio-pika       # AsyncAMQPDispatcher
```

---

Status
------

Active. `v0.10.0`. Used in production as part of the gaia-ouranos ecosystem.
Python 3.11–3.14 supported, tested in CI across all versions.
