#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["mcp>=1.30,<2", "httpx"]
# ///
"""Tests for the browser MCP server against a fake camofox server, run with:

uv run plugins/tests/test_browser.py
"""

from __future__ import annotations

import base64
import json
import os
import re
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

KEY = "test-camofox-key"
PNG = b"\x89PNG\r\n\x1a\nfake"


class FakeCamofox(BaseHTTPRequestHandler):
    """The routes the plugin uses, with the snapshot paging of the real server."""

    tabs: dict[str, dict[str, Any]] = {}
    calls: list[tuple[str, dict[str, Any]]] = []
    fail: set[str] = set()

    def log_message(self, *args: Any) -> None:
        pass

    def _send(self, status: int, body: bytes, ctype: str = "application/json") -> None:
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _json(self, status: int, value: Any) -> None:
        self._send(status, json.dumps(value).encode())

    def _handle(self, args: dict[str, Any]) -> None:
        path = urlsplit(self.path).path
        action = path.rsplit("/", 1)[1]
        self.calls.append((action, args))
        if self.headers.get("Authorization") != f"Bearer {KEY}":
            return self._json(401, {"error": "Unauthorized"})
        if path == "/tabs":
            tab_id = f"tab-{len(self.tabs)}"
            self.tabs[tab_id] = {"user": args["userId"], "url": args["url"], "text": "page"}
            return self._json(200, {"tabId": tab_id, "url": args["url"]})
        tab = self.tabs.get(path.split("/")[2])
        if tab is None or tab["user"] != args["userId"]:
            return self._json(404, {"error": "Tab not found"})
        if action in self.fail:
            return self._json(500, {"error": "Internal server error"})
        if action == "screenshot":
            return self._send(200, PNG, "image/png")
        if action == "navigate":
            tab["url"] = args["url"]
        if action != "snapshot":
            return self._json(200, {"ok": True})

        # Like lib/snapshot.js: the window, a marker, then the end of the page again.
        text, offset = tab["text"], int(args["offset"])
        total = len(text)
        if total > 80_000:
            offset = min(offset, total - 5_000)
            end = offset + 74_800
            marker = "\n[... truncated ...]\n" if end < total - 5_000 else "\n"
            text = text[offset:end] + marker + text[-5_000:]
        self._json(200, {"url": tab["url"], "snapshot": text, "totalChars": total})

    def do_GET(self) -> None:
        query = parse_qs(urlsplit(self.path).query)
        self._handle({k: v[0] for k, v in query.items()})

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        self._handle(json.loads(self.rfile.read(length)))


server = ThreadingHTTPServer(("127.0.0.1", 0), FakeCamofox)
os.environ["CAMOFOX_URL"] = f"http://127.0.0.1:{server.server_port}"
os.environ["CAMOFOX_API_KEY"] = KEY
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "browser"))

import browser  # noqa: E402
from mcp.shared.memory import (  # noqa: E402
    create_connected_server_and_client_session as connect,
)


HEADERS = dict(browser._http.headers)


class BrowserTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        threading.Thread(target=server.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls) -> None:
        server.shutdown()
        server.server_close()

    def setUp(self) -> None:
        FakeCamofox.tabs.clear()
        FakeCamofox.calls.clear()
        FakeCamofox.fail.clear()
        browser.SETTLE_SECONDS = 0
        browser._http = browser.httpx.AsyncClient(
            base_url=os.environ["CAMOFOX_URL"], headers=HEADERS
        )

    async def asyncTearDown(self) -> None:
        await browser._http.aclose()

    async def call(self, tool: str, *, error: bool = False, **args: Any) -> Any:
        async with connect(browser.mcp._mcp_server) as client:
            result = await client.call_tool(tool, {"session_id": "s1", **args})
        self.assertEqual(bool(result.isError), error, result.content)
        block = result.content[0]
        return block.text if block.type == "text" else block

    async def test_every_tool_takes_the_session_id_core_binds(self) -> None:
        async with connect(browser.mcp._mcp_server) as client:
            tools = (await client.list_tools()).tools
        self.assertEqual(
            {t.name for t in tools},
            {"open", "snapshot", "click", "type", "scroll", "screenshot"},
        )
        for tool in tools:
            self.assertIn("session_id", tool.inputSchema["required"], tool.name)

    async def test_open_creates_a_tab_then_reuses_it(self) -> None:
        text = await self.call("open", url="https://a.test/")
        self.assertEqual(text, "tab_id: tab-0\nurl: https://a.test/\npage")
        text = await self.call("open", url="https://b.test/", tab_id="tab-0")
        self.assertIn("url: https://b.test/", text)
        self.assertEqual(len(FakeCamofox.tabs), 1)

    async def test_another_session_cannot_use_the_tab(self) -> None:
        await self.call("open", url="https://a.test/")
        for tool, args in [
            ("snapshot", {}),
            ("click", {"ref": "e1"}),
            ("type", {"ref": "e1", "text": "x"}),
            ("scroll", {}),
            ("screenshot", {}),
            ("open", {"url": "https://b.test/"}),
        ]:
            text = await self.call(
                tool, error=True, session_id="s2", tab_id="tab-0", **args
            )
            self.assertIn("Tab not found", text, tool)

    async def test_tab_id_cannot_reach_another_route(self) -> None:
        await self.call("snapshot", error=True, tab_id="../sessions/s2")
        self.assertEqual(FakeCamofox.calls[-1][0], "snapshot")

    async def test_paging_returns_every_character_once(self) -> None:
        await self.call("open", url="https://a.test/")
        for total in (10, 15_000, 15_001, 79_999, 80_000, 80_001, 200_123):
            with self.subTest(total=total):
                # Unique markers show a skipped or repeated part. CJK fills 3 bytes.
                page = "".join(f"頁{i:07d}" for i in range(total // 8 + 1))[:total]
                FakeCamofox.tabs["tab-0"]["text"] = page
                got, offset = "", 0
                while True:
                    text = await self.call("snapshot", tab_id="tab-0", offset=offset)
                    self.assertLess(len(text.encode()), 64 * 1024)
                    body = text.split("\n", 2)[2]
                    more = re.search(r"\n\[more: call snapshot with offset=(\d+)\]$", body)
                    if more is None:
                        got += body
                        break
                    got += body[: more.start()]
                    offset = int(more[1])
                self.assertEqual(got, page)

    async def test_type_presses_enter_only_when_asked(self) -> None:
        await self.call("open", url="https://a.test/")
        for submit, expected in [
            (False, ["type", "snapshot"]),
            (True, ["type", "press", "wait", "snapshot"]),
        ]:
            FakeCamofox.calls.clear()
            await self.call("type", tab_id="tab-0", ref="e1", text="hi", submit=submit)
            self.assertEqual([name for name, _ in FakeCamofox.calls], expected)

    async def test_error_says_whether_the_action_was_done(self) -> None:
        await self.call("open", url="https://a.test/")
        FakeCamofox.fail = {"snapshot"}
        text = await self.call("click", error=True, tab_id="tab-0", ref="e1")
        self.assertIn("The click was done", text)
        text = await self.call("open", error=True, url="https://b.test/")
        self.assertIn("Opened tab_id tab-1", text)
        FakeCamofox.fail = {"click"}
        text = await self.call("click", error=True, tab_id="tab-0", ref="e1")
        self.assertNotIn("was done", text)

    async def test_screenshot_is_a_png_image(self) -> None:
        await self.call("open", url="https://a.test/")
        block = await self.call("screenshot", tab_id="tab-0")
        self.assertEqual((block.type, block.mimeType), ("image", "image/png"))
        self.assertEqual(base64.b64decode(block.data), PNG)

    async def test_browser_down_is_a_plain_error(self) -> None:
        await browser._http.aclose()
        browser._http = browser.httpx.AsyncClient(base_url="http://127.0.0.1:1")
        text = await self.call("open", error=True, url="https://a.test/")
        self.assertIn("The browser did not answer (ConnectError)", text)


if __name__ == "__main__":
    unittest.main()
