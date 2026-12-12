#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["websockets>=15,<18"]
# ///
"""A small client for the Rosetta plugin protocol (docs/protocol.md).

Copy this file next to a plugin. It owns the WebSocket, JSON-RPC ids, events,
hook calls and reconnecting. Core may call a hook while `initialize` is still
outstanding: the reader starts first and core requests run in their own tasks.
Events reach `on_event` one at a time, in arrival order.

    client = RosettaClient(url, token, "my-plugin/0.1.0", on_event=handle)
    await client.run()          # returns only on close() or FatalError
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import random
import sys
from collections.abc import Awaitable, Callable
from typing import Any

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus, WebSocketException

Params = dict[str, Any]
HookHandler = Callable[[Params], Awaitable[Params]]
EventHandler = Callable[[Params], Awaitable[None]]
ReadyHandler = Callable[[], Awaitable[None]]

# Reconnecting cannot fix these. Everything else is treated as transient.
_FATAL = frozenset(
    {"unauthorized", "forbidden", "unsupported_version", "invalid", "conflict"}
)
_PRE_READY = frozenset({"initialize", "events.subscribe", "events.ack"})


class FatalError(Exception):
    """A configuration or authentication problem; do not reconnect."""


class ConnectionLost(Exception):
    """The socket is gone. The caller may retry after a reconnect."""


class RosettaError(Exception):
    """An error reply from core."""

    def __init__(self, code: str, message: str, data: Any = None) -> None:
        super().__init__(f"{code}: {message}")
        self.code, self.message, self.data = code, message, data


class _UnknownMethod(Exception):
    pass


def _parse_error(message: Params) -> RosettaError:
    error = message.get("error")
    error = error if isinstance(error, dict) else {}
    data = error.get("data")
    code = data.get("code") if isinstance(data, dict) else None
    if not isinstance(code, str) or not code:
        code = "jsonrpc"
    return RosettaError(code, str(error.get("message") or "request failed"), data)


def _error_reply(
    req_id: Any, code: int, message: str, data_code: str | None = None
) -> Params:
    error: Params = {"code": code, "message": message}
    if data_code is not None:
        error["data"] = {"code": data_code}
    return {"jsonrpc": "2.0", "id": req_id, "error": error}


class RosettaClient:
    def __init__(
        self,
        url: str,
        token: str,
        software: str,
        *,
        hooks: list[str] | tuple[str, ...] = (),
        on_event: EventHandler | None = None,
        on_hook: HookHandler | None = None,
        on_ready: ReadyHandler | None = None,
        initial_backoff: float = 0.5,
        max_backoff: float = 30.0,
        request_timeout: float = 30.0,
    ) -> None:
        self.url, self.token, self.software = url, token, software
        self._hooks = list(hooks)
        self._on_event, self._on_hook, self._on_ready = on_event, on_hook, on_ready
        self._initial_backoff, self._max_backoff = initial_backoff, max_backoff
        self._request_timeout = request_timeout
        self.plugin: str | None = None
        self._ids = itertools.count(1)
        self._pending: dict[int, asyncio.Future[Any]] = {}
        self._tasks: set[asyncio.Task[Any]] = set()
        self._subscriptions: dict[str, Params] = {}
        self._events: asyncio.Queue[Params] = asyncio.Queue()
        self._ready, self._stop = asyncio.Event(), asyncio.Event()
        self._ws: Any = None
        self._closing = False
        self._fatal: FatalError | None = None
        self._attempt = 0

    @property
    def connected(self) -> bool:
        return self._ready.is_set() and self._ws is not None

    async def wait_ready(self, timeout: float | None = None) -> None:
        """Wait until initialize and all subscriptions have succeeded."""
        if self._ready.is_set():
            return
        if self._closing:
            raise ConnectionLost("client stopped")
        waiters = [
            asyncio.create_task(self._ready.wait()),
            asyncio.create_task(self._stop.wait()),
        ]
        try:
            done, _ = await asyncio.wait(
                waiters, timeout=timeout, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            for task in waiters:
                task.cancel()
            await asyncio.gather(*waiters, return_exceptions=True)
        if self._ready.is_set():
            return
        if not done:
            raise TimeoutError("timed out waiting for the connection")
        raise ConnectionLost("client stopped")

    async def run(self) -> None:
        """Stay connected until close() or a fatal error."""
        events = asyncio.create_task(self._event_loop())
        try:
            while not self._closing and not self._stop.is_set():
                try:
                    await self._connect_once()
                except FatalError:
                    raise
                except RosettaError as exc:
                    if exc.code in _FATAL:
                        raise FatalError(f"core refused the plugin: {exc}") from exc
                    self._log(f"request failed: {exc}")
                except (
                    ConnectionLost,
                    TimeoutError,
                    OSError,
                    WebSocketException,
                ) as exc:
                    if self._closing or self._stop.is_set():
                        break
                    self._log(f"disconnected: {exc}")
                if self._closing or self._stop.is_set():
                    break
                delay = min(self._max_backoff, self._initial_backoff * 2**self._attempt)
                self._attempt = min(self._attempt + 1, 10)
                delay *= random.uniform(0.8, 1.2)
                self._log(f"reconnecting in {delay:.2f}s")
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stop.wait(), timeout=delay)
        finally:
            events.cancel()
            for task in list(self._tasks):
                task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await events
            self._ready.clear()
            self._fail_pending(ConnectionLost("client stopped"))
            ws, self._ws = self._ws, None
            if ws is not None:
                with contextlib.suppress(Exception):
                    await ws.close()
        if self._fatal is not None:
            raise self._fatal

    async def _connect_once(self) -> None:
        try:
            ws = await connect(
                self.url,
                additional_headers={"Authorization": f"Bearer {self.token}"},
                open_timeout=10,
                max_size=8 * 1024 * 1024,
            )
        except InvalidStatus as exc:
            status = getattr(exc.response, "status_code", 0)
            if status in (401, 403):
                raise FatalError(
                    f"core rejected the plugin token (HTTP {status}); "
                    "check the token and the plugin permissions"
                ) from exc
            raise ConnectionLost(f"websocket handshake failed (HTTP {status})") from exc
        self._ws = ws
        if self._closing or self._stop.is_set():
            with contextlib.suppress(Exception):
                await ws.close()
            raise ConnectionLost("client stopped")
        self._ready.clear()
        reader = asyncio.create_task(self._read_loop(ws))
        try:
            await self._initialize()
            for name, sub in list(self._subscriptions.items()):
                await self.request(
                    "events.subscribe",
                    {"name": name, **sub},
                    timeout=self._request_timeout,
                )
            if self._closing or self._stop.is_set():
                raise ConnectionLost("client stopped")
            self._attempt = 0
            self._ready.set()
            if self._on_ready is not None:
                self._spawn(self._call_ready())
            await reader
        finally:
            reader.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await reader
            if self._ws is ws:
                self._ws = None
            self._ready.clear()
            self._fail_pending(ConnectionLost("connection closed"))

    async def _initialize(self) -> None:
        params = {
            "versions": [1],
            "hooks": list(self._hooks),
            "software": self.software,
        }
        try:
            result = await self.request(
                "initialize", params, timeout=self._request_timeout
            )
        except RosettaError as exc:
            if exc.code in _FATAL:
                raise FatalError(f"initialize was refused: {exc}") from exc
            raise
        result = result if isinstance(result, dict) else {}
        if result.get("version") != 1:
            raise FatalError(
                f"core selected unsupported protocol version {result.get('version')!r}"
            )
        plugin = result.get("plugin")
        self.plugin = plugin if isinstance(plugin, str) else None

    async def _read_loop(self, ws: Any) -> None:
        try:
            async for raw in ws:
                try:
                    message = json.loads(raw)
                except (TypeError, ValueError):
                    continue
                self._dispatch(ws, message)
        except ConnectionClosed:
            pass
        finally:
            self._fail_pending(ConnectionLost("connection closed"))

    def _dispatch(self, ws: Any, message: Any) -> None:
        if not isinstance(message, dict):
            return
        method = message.get("method")
        if isinstance(method, str):
            if "id" in message:
                self._spawn(self._handle_request(ws, message))
            else:
                self._handle_notification(message)
        elif "id" in message:
            future = self._pending.pop(message["id"], None)
            if future is None or future.done():
                return
            if "error" in message:
                future.set_exception(_parse_error(message))
            else:
                future.set_result(message.get("result"))

    def _handle_notification(self, message: Params) -> None:
        if message.get("method") == "event":
            params = message.get("params")
            if isinstance(params, dict):
                self._events.put_nowait(params)
        elif message.get("method") == "superseded":
            # A newer connection registered the same subscription or hook.
            # Reconnecting would only take it back, so stop for good.
            self._fatal = FatalError(
                "another connection took over this plugin's hook or subscription"
            )
            self._closing = True
            self._stop.set()
            if self._ws is not None:
                self._spawn(self._ws.close())

    async def _handle_request(self, ws: Any, message: Params) -> None:
        req_id, method = message.get("id"), message.get("method")
        try:
            if method != "hook.call":
                raise _UnknownMethod
            if self._on_hook is None:
                raise RosettaError("internal", "plugin has no hook handler")
            params = message.get("params")
            if not isinstance(params, dict):
                raise RosettaError("invalid", "hook.call params must be an object")
            reply: Params = {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": await self._on_hook(params),
            }
        except _UnknownMethod:
            reply = _error_reply(req_id, -32601, "method not found")
        except RosettaError as exc:
            reply = _error_reply(req_id, -32000, str(exc), exc.code)
        except Exception as exc:  # never leave core waiting for this hook
            self._log(f"hook handler failed: {exc!r}")
            reply = _error_reply(req_id, -32000, "hook handler failed", "internal")
        try:
            await ws.send(json.dumps(reply, separators=(",", ":"), ensure_ascii=False))
        except (ConnectionClosed, OSError):
            pass

    async def _event_loop(self) -> None:
        while True:
            params = await self._events.get()
            if self._on_event is None:
                continue
            try:
                await self._on_event(params)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # one bad event must not stop the stream
                self._log(f"event handler failed: {exc!r}")

    async def _call_ready(self) -> None:
        try:
            await self._on_ready()  # type: ignore[misc]
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._log(f"ready handler failed: {exc!r}")

    async def request(
        self, method: str, params: Params | None = None, timeout: float | None = None
    ) -> Any:
        """Send a request and wait for the reply with the matching id."""
        if not self._ready.is_set() and method not in _PRE_READY:
            raise ConnectionLost("not initialized")
        ws = self._ws
        if ws is None:
            raise ConnectionLost("not connected")
        future: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        req_id = next(self._ids)
        self._pending[req_id] = future
        try:
            await self._send(
                ws,
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "method": method,
                    "params": params or {},
                },
            )
            return (
                await future
                if timeout is None
                else await asyncio.wait_for(future, timeout)
            )
        finally:
            self._pending.pop(req_id, None)

    async def _send(self, ws: Any, message: Params) -> None:
        try:
            await ws.send(
                json.dumps(message, separators=(",", ":"), ensure_ascii=False)
            )
        except (ConnectionClosed, OSError) as exc:
            self._ready.clear()  # make wait_ready wait for the next socket
            raise ConnectionLost(str(exc)) from exc

    async def subscribe(
        self, name: str, filter: Params | None = None, from_: str | None = None
    ) -> None:
        """Remember a subscription; it is restored after every reconnect."""
        sub: Params = {"filter": filter or {}}
        if from_:
            sub["from"] = from_
        self._subscriptions[name] = sub
        if self._ready.is_set():
            await self.request(
                "events.subscribe", {"name": name, **sub}, timeout=self._request_timeout
            )

    async def ack(self, name: str, cursor: int) -> None:
        await self.request(
            "events.ack",
            {"name": name, "cursor": cursor},
            timeout=self._request_timeout,
        )

    async def close(self) -> None:
        self._closing = True
        self._stop.set()
        self._ready.clear()
        if self._ws is not None:
            with contextlib.suppress(Exception):
                await self._ws.close()
        for task in list(self._tasks):
            task.cancel()

    def _spawn(self, coro: Awaitable[Any]) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    def _fail_pending(self, exc: Exception) -> None:
        self._ready.clear()  # before waiters wake: the old socket is gone
        pending = list(self._pending.values())
        self._pending.clear()
        for future in pending:
            if not future.done():
                future.set_exception(exc)

    @staticmethod
    def _log(message: str) -> None:
        print(f"rosetta: {message}", file=sys.stderr, flush=True)
