#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["mcp>=1.30,<2", "pyyaml"]
# ///
"""Tests for the skills MCP server, run with:

uv run plugins/tests/test_skills.py
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import shutil
import socket
import tempfile
import unittest
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

from mcp import ClientSession, types
from mcp.client.streamable_http import streamable_http_client

PLUGINS = Path(__file__).resolve().parents[1]
WORKTREE = PLUGINS.parent
SKILLS_SCRIPT = PLUGINS / "skills" / "skills.py"
EXAMPLE_SKILLS_DIR = WORKTREE / "examples" / "config" / "skills"
FORBIDDEN_PORTS = {8787, 8000, 8001, 8002}


def async_test(timeout: float = 45) -> Callable:
    def decorate(fn: Callable) -> Callable:
        def wrapper(self: unittest.TestCase) -> None:
            async def run() -> None:
                await asyncio.wait_for(fn(self), timeout)

            try:
                asyncio.run(run())
            except TimeoutError:
                self.fail(f"{fn.__name__} timed out after {timeout}s")

        wrapper.__name__ = fn.__name__
        wrapper.__doc__ = fn.__doc__
        return wrapper

    return decorate


def free_port() -> int:
    for _ in range(20):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
            if port not in FORBIDDEN_PORTS:
                return port
    raise RuntimeError("could not find an allowed free port")


def write_skill(
    root: Path,
    name: str,
    description: str,
    body: str = "# Instructions\n\nFollow these steps.\n",
    *,
    extra_yaml: str = "",
    bom: bool = False,
    crlf: bool = False,
    files: dict[str, bytes | str] | None = None,
) -> Path:
    folder = root / name
    folder.mkdir(parents=True, exist_ok=True)
    fm_lines = ["---", f"name: {name}", f"description: {description}"]
    if extra_yaml:
        fm_lines.append(extra_yaml)
    fm_lines.append("---")
    content = "\n".join(fm_lines) + "\n\n" + body
    if crlf:
        content = content.replace("\n", "\r\n")
    raw = content.encode("utf-8")
    if bom:
        raw = b"\xef\xbb\xbf" + raw
    (folder / "SKILL.md").write_bytes(raw)
    if files:
        for rel, data in files.items():
            dest = folder / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            if isinstance(data, bytes):
                dest.write_bytes(data)
            else:
                dest.write_text(data, encoding="utf-8", newline="")
    return folder


def result_text(result: types.CallToolResult) -> str:
    return "\n".join(
        item.text for item in result.content if getattr(item, "type", "") == "text"
    )


class RunningServer:
    def __init__(
        self,
        proc: asyncio.subprocess.Process,
        url: str,
        stderr_lines: list[str],
        stderr_task: asyncio.Task[None],
    ) -> None:
        self.proc = proc
        self.url = url
        self.stderr_lines = stderr_lines
        self._stderr_task = stderr_task

    @property
    def stderr(self) -> str:
        return "".join(self.stderr_lines)

    async def stop(self) -> None:
        if self.proc.returncode is None:
            self.proc.terminate()
            try:
                await asyncio.wait_for(self.proc.wait(), 10)
            except TimeoutError:
                self.proc.kill()
                await self.proc.wait()
        with contextlib.suppress(asyncio.CancelledError, TimeoutError):
            await asyncio.wait_for(self._stderr_task, 5)


@contextlib.asynccontextmanager
async def start_server(skills_dir: Path) -> AsyncIterator[RunningServer]:
    port = free_port()
    env = os.environ.copy()
    env["SKILLS_DIR"] = str(skills_dir)
    env["SKILLS_PORT"] = str(port)
    proc = await asyncio.create_subprocess_exec(
        "uv",
        "run",
        str(SKILLS_SCRIPT),
        cwd=str(WORKTREE),
        env=env,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stderr_lines: list[str] = []
    ready = asyncio.Event()

    async def read_stderr() -> None:
        assert proc.stderr is not None
        while True:
            raw = await proc.stderr.readline()
            if not raw:
                break
            line = raw.decode(errors="replace")
            stderr_lines.append(line)
            if f"http://127.0.0.1:{port}/mcp" in line:
                ready.set()

    stderr_task = asyncio.create_task(read_stderr())

    async def wait_ready() -> None:
        await ready.wait()
        while True:
            if proc.returncode is not None:
                raise RuntimeError(
                    f"skills server exited early ({proc.returncode}): {''.join(stderr_lines)}"
                )
            try:
                _r, writer = await asyncio.open_connection("127.0.0.1", port)
                writer.close()
                await writer.wait_closed()
                return
            except OSError:
                await asyncio.sleep(0.05)

    server = RunningServer(
        proc, f"http://127.0.0.1:{port}/mcp", stderr_lines, stderr_task
    )
    try:
        await asyncio.wait_for(wait_ready(), 30)
        yield server
    finally:
        await server.stop()


class SkillsServerTests(unittest.TestCase):
    @async_test(30)
    async def test_missing_skills_dir_exits_with_code_1(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "does-not-exist"
            env = os.environ.copy()
            env["SKILLS_DIR"] = str(missing)
            env["SKILLS_PORT"] = str(free_port())
            proc = await asyncio.create_subprocess_exec(
                "uv",
                "run",
                str(SKILLS_SCRIPT),
                cwd=str(WORKTREE),
                env=env,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            _, stderr = await asyncio.wait_for(proc.communicate(), 20)
            self.assertEqual(proc.returncode, 1)
            self.assertIn("SKILLS_DIR", stderr.decode(errors="replace"))

    @async_test(45)
    async def test_catalog_view_files_and_real_example_skill(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Plain file and hidden directory in SKILLS_DIR must be ignored silently.
            (root / "README.txt").write_text("ignore me", encoding="utf-8")
            (root / ".hidden-skill").mkdir()
            (root / ".hidden-skill" / "SKILL.md").write_text(
                "---\nname: .hidden-skill\ndescription: hidden\n---\n", encoding="utf-8"
            )

            exact_script = "line1\r\nline2\n\tindented  \n"
            write_skill(
                root,
                "alpha-tool",
                "  First\n  multi-line   description  ",
                body="# Alpha\n\nBody text.\n",
                extra_yaml="author: someone\ntags:\n  - demo",
                bom=True,
                crlf=True,
                files={
                    "scripts/run.py": exact_script,
                    "notes.txt": "hello notes\n",
                    ".secret": "hidden file",
                    ".hidden_dir/inside.txt": "hidden dir file",
                },
            )
            write_skill(root, "plain-only", "No extra files here.")
            many_files = {f"data/f{i:03d}.txt": f"file {i}\n" for i in range(105)}
            write_skill(root, "many-files", "Has over 100 files.", files=many_files)

            async with start_server(root) as server:
                self.assertIn("(3 skills)", server.stderr)
                self.assertNotIn("skipping", server.stderr)

                async with (
                    streamable_http_client(server.url) as (read, write, _),
                    ClientSession(read, write) as session,
                ):
                    init = await session.initialize()
                    self.assertIsNotNone(init.capabilities.tools)
                    self.assertTrue(init.capabilities.tools.listChanged)

                    listed = await session.list_tools()
                    self.assertEqual([t.name for t in listed.tools], ["view"])
                    tool = listed.tools[0]
                    self.assertIsNotNone(tool.annotations)
                    self.assertTrue(tool.annotations.readOnlyHint)
                    self.assertTrue(tool.annotations.idempotentHint)
                    self.assertFalse(tool.annotations.destructiveHint)

                    desc = tool.description or ""
                    self.assertIn("read it before you start", desc.lower())
                    self.assertIn("only gives instructions", desc.lower())
                    self.assertIn("- alpha-tool: First multi-line description", desc)
                    self.assertIn("- plain-only: No extra files here.", desc)
                    self.assertNotIn(".hidden-skill", desc)

                    # view without path: complete SKILL.md + sorted non-hidden extras
                    res = await session.call_tool("view", {"name": "alpha-tool"})
                    self.assertFalse(res.isError)
                    text = result_text(res)
                    self.assertIn("# Alpha", text)
                    self.assertIn("- notes.txt", text)
                    self.assertIn("- scripts/run.py", text)
                    self.assertNotIn(".secret", text)
                    self.assertNotIn(".hidden_dir", text)
                    self.assertIn('name="alpha-tool", path="<path>"', text)

                    # view without path when no extra files exist
                    plain = await session.call_tool("view", {"name": "plain-only"})
                    self.assertFalse(plain.isError)
                    self.assertNotIn("Additional files", result_text(plain))

                    # >100 extra files truncated with count
                    many = await session.call_tool("view", {"name": "many-files"})
                    self.assertFalse(many.isError)
                    many_text = result_text(many)
                    self.assertIn("data/f000.txt", many_text)
                    self.assertIn("data/f099.txt", many_text)
                    self.assertNotIn("data/f100.txt", many_text)
                    self.assertIn("5 more files", many_text)

                    # view with path: exact byte-for-byte text, nothing else
                    script_res = await session.call_tool(
                        "view", {"name": "alpha-tool", "path": "scripts/run.py"}
                    )
                    self.assertFalse(script_res.isError)
                    self.assertEqual(result_text(script_res), exact_script)

                    # Reads directly from disk (no cache)
                    updated_notes = "updated live on disk\n"
                    (root / "alpha-tool" / "notes.txt").write_text(
                        updated_notes, encoding="utf-8"
                    )
                    notes_res = await session.call_tool(
                        "view", {"name": "alpha-tool", "path": "notes.txt"}
                    )
                    self.assertFalse(notes_res.isError)
                    self.assertEqual(result_text(notes_res), updated_notes)

                    # Unknown skill lists known names
                    bad_skill = await session.call_tool("view", {"name": "nope"})
                    self.assertTrue(bad_skill.isError)
                    bad_skill_text = result_text(bad_skill)
                    self.assertIn("alpha-tool", bad_skill_text)
                    self.assertIn("plain-only", bad_skill_text)

                    # Unknown file lists available files
                    bad_file = await session.call_tool(
                        "view", {"name": "alpha-tool", "path": "missing.py"}
                    )
                    self.assertTrue(bad_file.isError)
                    bad_file_text = result_text(bad_file)
                    self.assertIn("notes.txt", bad_file_text)
                    self.assertIn("scripts/run.py", bad_file_text)

        # Also verify the real example skill in examples/config/skills
        async with (
            start_server(EXAMPLE_SKILLS_DIR) as server,
            streamable_http_client(server.url) as (read, write, _),
            ClientSession(read, write) as session,
        ):
            await session.initialize()
            listed = await session.list_tools()
            self.assertIn("- cpu-report:", listed.tools[0].description or "")
            res = await session.call_tool("view", {"name": "cpu-report"})
            self.assertFalse(res.isError)
            self.assertIn("scripts/plot_cpu.py", result_text(res))
            script = await session.call_tool(
                "view", {"name": "cpu-report", "path": "scripts/plot_cpu.py"}
            )
            self.assertFalse(script.isError)
            self.assertEqual(
                result_text(script),
                (
                    EXAMPLE_SKILLS_DIR / "cpu-report" / "scripts" / "plot_cpu.py"
                ).read_text(encoding="utf-8"),
            )

    @async_test(45)
    async def test_every_invalid_skill_reason_is_skipped_and_logged(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "skills"
            outside = base / "outside"
            root.mkdir()
            outside.mkdir()
            (outside / "SKILL.md").write_text(
                "---\nname: outside-link\ndescription: escaped\n---\n", encoding="utf-8"
            )

            write_skill(root, "good-skill", "A valid skill.")

            # 1. Missing SKILL.md
            (root / "no-skill-md").mkdir()
            # 2. Missing frontmatter
            (root / "no-frontmatter").mkdir()
            (root / "no-frontmatter" / "SKILL.md").write_text(
                "# Just markdown\n", encoding="utf-8"
            )
            # 3. Unclosed frontmatter
            (root / "unclosed-fm").mkdir()
            (root / "unclosed-fm" / "SKILL.md").write_text(
                "---\nname: unclosed-fm\ndescription: oops\n", encoding="utf-8"
            )
            # 4. Broken YAML
            (root / "broken-yaml").mkdir()
            (root / "broken-yaml" / "SKILL.md").write_text(
                "---\nname: [broken\n---\n", encoding="utf-8"
            )
            # 5. Hostile YAML tag
            (root / "hostile-yaml").mkdir()
            (root / "hostile-yaml" / "SKILL.md").write_text(
                "---\nname: !!python/object/apply:os.system ['echo pwned']\ndescription: bad\n---\n",
                encoding="utf-8",
            )
            # 6. Non-mapping YAML
            (root / "list-yaml").mkdir()
            (root / "list-yaml" / "SKILL.md").write_text(
                "---\n- item1\n- item2\n---\n", encoding="utf-8"
            )
            # 7. Missing name
            (root / "missing-name").mkdir()
            (root / "missing-name" / "SKILL.md").write_text(
                "---\ndescription: no name\n---\n", encoding="utf-8"
            )
            # 8. Invalid name formats: uppercase, leading/trailing/double hyphen, >64 chars
            for bad_name in [
                "BadUpper",
                "-leading",
                "trailing-",
                "double--hyphen",
                "under_score",
                "a" * 65,
            ]:
                (root / bad_name).mkdir()
                (root / bad_name / "SKILL.md").write_text(
                    f"---\nname: {bad_name}\ndescription: bad name\n---\n",
                    encoding="utf-8",
                )
            # 9. Name mismatch with folder
            (root / "folder-a").mkdir()
            (root / "folder-a" / "SKILL.md").write_text(
                "---\nname: folder-b\ndescription: mismatch\n---\n", encoding="utf-8"
            )
            # 10. Missing / empty / too-long description
            (root / "no-desc").mkdir()
            (root / "no-desc" / "SKILL.md").write_text(
                "---\nname: no-desc\n---\n", encoding="utf-8"
            )
            (root / "empty-desc").mkdir()
            (root / "empty-desc" / "SKILL.md").write_text(
                "---\nname: empty-desc\ndescription: '   '\n---\n", encoding="utf-8"
            )
            (root / "long-desc").mkdir()
            (root / "long-desc" / "SKILL.md").write_text(
                f"---\nname: long-desc\ndescription: {'x' * 1025}\n---\n",
                encoding="utf-8",
            )
            # 11. Symlinked skill folder pointing outside SKILLS_DIR
            os.symlink(outside, root / "outside-link")
            # 12. SKILL.md symlink pointing outside skill folder
            (root / "symlink-md").mkdir()
            os.symlink(outside / "SKILL.md", root / "symlink-md" / "SKILL.md")

            async with start_server(root) as server:
                self.assertIn("(1 skills)", server.stderr)
                for expected_skip in [
                    "no-skill-md",
                    "no-frontmatter",
                    "unclosed-fm",
                    "broken-yaml",
                    "hostile-yaml",
                    "list-yaml",
                    "missing-name",
                    "BadUpper",
                    "-leading",
                    "trailing-",
                    "double--hyphen",
                    "under_score",
                    "a" * 65,
                    "folder-a",
                    "no-desc",
                    "empty-desc",
                    "long-desc",
                    "outside-link",
                    "symlink-md",
                ]:
                    self.assertIn(f"skipping {expected_skip!r}", server.stderr)

                async with (
                    streamable_http_client(server.url) as (read, write, _),
                    ClientSession(read, write) as session,
                ):
                    await session.initialize()
                    listed = await session.list_tools()
                    desc = listed.tools[0].description or ""
                    self.assertIn("- good-skill: A valid skill.", desc)
                    self.assertNotIn("outside-link", desc)
                    self.assertNotIn("broken-yaml", desc)

                    # Valid skill works; invalid/outside skills are refused
                    ok = await session.call_tool("view", {"name": "good-skill"})
                    self.assertFalse(ok.isError)
                    esc = await session.call_tool("view", {"name": "outside-link"})
                    self.assertTrue(esc.isError)
                    self.assertIn("good-skill", result_text(esc))

    @async_test(45)
    async def test_path_safety_fifo_binary_and_60kib_boundary(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            root = base / "skills"
            outside = base / "outside"
            root.mkdir()
            outside.mkdir()
            secret = outside / "secret.txt"
            secret.write_text("TOP SECRET", encoding="utf-8")

            skill_dir = write_skill(
                root,
                "safe-test",
                "Safety test skill.",
                files={
                    "sub/ok.txt": "ok\n",
                    ".env": "TOP SECRET",
                    ".git/config": "TOP SECRET",
                    "exact60k.txt": "a" * (60 * 1024),
                    "over60k.txt": "b" * (60 * 1024 + 1),
                    "binary.bin": b"\x89PNG\r\n\x1a\n\xff\xfe\x00\x01",
                    "nul.bin": b"hello\x00world",
                },
            )
            os.symlink(secret, skill_dir / "escape.txt")
            os.symlink(outside / "missing.txt", skill_dir / "broken_escape.txt")
            os.symlink("loop", skill_dir / "loop")
            os.mkfifo(skill_dir / "pipe.fifo")
            os.symlink(outside, root / "escaped-skill")

            async with (
                start_server(root) as server,
                streamable_http_client(server.url) as (read, write, _),
                ClientSession(read, write) as session,
            ):
                await session.initialize()

                # Every path refusal
                refused_paths = [
                    "/etc/passwd",
                    "../outside/secret.txt",
                    "sub/../../outside/secret.txt",
                    "sub/ok.txt\x00.txt",
                    "",
                    "escape.txt",
                    "broken_escape.txt",
                    "sub",
                    ".env",
                    "./.git/config",
                    "loop",
                ]
                for bad_path in refused_paths:
                    res = await session.call_tool(
                        "view", {"name": "safe-test", "path": bad_path}
                    )
                    self.assertTrue(res.isError, f"expected error for {bad_path!r}")
                    self.assertNotIn("TOP SECRET", result_text(res))

                long_name = await session.call_tool("view", {"name": "a" * 300})
                self.assertIn("Known skills", result_text(long_name))

                # Symlinked skill folder outside SKILLS_DIR
                esc_skill = await session.call_tool(
                    "view", {"name": "escaped-skill", "path": "secret.txt"}
                )
                self.assertTrue(esc_skill.isError)
                self.assertNotIn("TOP SECRET", result_text(esc_skill))

                # FIFO must not block and must return error
                fifo_res = await asyncio.wait_for(
                    session.call_tool(
                        "view", {"name": "safe-test", "path": "pipe.fifo"}
                    ),
                    5,
                )
                self.assertTrue(fifo_res.isError)
                self.assertIn("regular file", result_text(fifo_res).lower())

                # Binary / non-UTF-8 files refused without partial content
                for bin_path in ("binary.bin", "nul.bin"):
                    bin_res = await session.call_tool(
                        "view", {"name": "safe-test", "path": bin_path}
                    )
                    self.assertTrue(bin_res.isError)
                    self.assertNotIn("PNG", result_text(bin_res))
                    self.assertNotIn("hello", result_text(bin_res))

                # 60 KiB exact boundary succeeds
                exact = await session.call_tool(
                    "view", {"name": "safe-test", "path": "exact60k.txt"}
                )
                self.assertFalse(exact.isError)
                self.assertEqual(len(result_text(exact)), 60 * 1024)

                # 60 KiB + 1 byte refused, never returns partial content
                over = await session.call_tool(
                    "view", {"name": "safe-test", "path": "over60k.txt"}
                )
                self.assertTrue(over.isError)
                self.assertIn("60 KiB", result_text(over))
                self.assertNotIn("bbbbbbbbbb", result_text(over))

    @async_test(45)
    async def test_long_catalog_shortens_descriptions_equally_and_keeps_all_names(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            names = [f"skill-{i:02d}" for i in range(40)]
            for name in names:
                write_skill(root, name, f"Description for {name} " + ("word " * 170))

            async with (
                start_server(root) as server,
                streamable_http_client(server.url) as (read, write, _),
                ClientSession(read, write) as session,
            ):
                await session.initialize()
                listed = await session.list_tools()
                desc = listed.tools[0].description or ""
                self.assertLess(len(desc), 16_000)
                for name in names:
                    self.assertIn(f"- {name}: ", desc)
                skill_lines = [
                    line for line in desc.splitlines() if line.startswith("- skill-")
                ]
                self.assertEqual(len(skill_lines), 40)
                # All descriptions are equally capped
                desc_lengths = [len(line.split(": ", 1)[1]) for line in skill_lines]
                self.assertLessEqual(max(desc_lengths) - min(desc_lengths), 2)

    @async_test(30)
    async def test_no_skills_directory(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            async with start_server(root) as server:
                self.assertIn("(0 skills)", server.stderr)
                async with (
                    streamable_http_client(server.url) as (read, write, _),
                    ClientSession(read, write) as session,
                ):
                    await session.initialize()
                    listed = await session.list_tools()
                    desc = listed.tools[0].description or ""
                    self.assertIn("no skills", desc.lower())
                    res = await session.call_tool("view", {"name": "anything"})
                    self.assertTrue(res.isError)
                    self.assertIn("no skills", result_text(res).lower())

    @async_test(60)
    async def test_bad_skills_do_not_hide_the_others(self) -> None:
        bad = {
            "bad-bool": "x: !!bool foo",
            "bad-int": "x: !!int ''",
            "bad-time": "x: !!timestamp foo",
            "bad-char": 'x: 1\ndescription: "a \\uD800 b"',
        }
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_skill(root, "bad-first", "Bad.", extra_yaml="x: !!bool foo")
            os.symlink("loop", root / "loop")
            # A full reply stays below the 64 KiB at which core cuts.
            names = {f"{i:03d}-{'n' * 60}.txt": "x" for i in range(100)}
            names["last.txt"] = "x"
            good = write_skill(root, "good", "Good.", body="b" * 60_000, files=names)
            (good / os.fsdecode(b"caf\xe9.txt")).write_text("x")

            changed: asyncio.Queue[None] = asyncio.Queue()

            async def on_message(message: Any) -> None:
                if isinstance(message, types.ServerNotification):
                    changed.put_nowait(None)

            async with (
                start_server(root) as server,
                streamable_http_client(server.url) as (read, write, _),
                ClientSession(read, write, message_handler=on_message) as session,
            ):
                await session.initialize()
                await session.list_tools()
                text = result_text(await session.call_tool("view", {"name": "good"}))
                self.assertLess(len(text.encode()), 64 * 1024)
                self.assertRegex(text, r"\.\.\. and \d+ more files\nRead one with")

                for name, line in bad.items():
                    write_skill(root, name, "Bad.", extra_yaml=line)
                write_skill(root, "later", "Later.")
                await asyncio.wait_for(changed.get(), 10)
                listed = (await session.list_tools()).tools[0].description or ""
                self.assertIn("- good: Good.\n- later: Later.", listed)
                self.assertNotIn("bad-", listed)
                unknown = await session.call_tool("view", {"name": "nope"})
                self.assertIn("Known skills: good, later", result_text(unknown))
                for name in ("bad-first", *bad):
                    self.assertIn(f"skipping '{name}'", server.stderr)

    @async_test(45)
    async def test_live_updates_and_disconnected_client_resilience(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_skill(root, "initial-skill", "Initial description.")

            async with start_server(root) as server:
                events_b: asyncio.Queue[str] = asyncio.Queue()

                async def on_message_b(message: Any) -> None:
                    if isinstance(message, types.ServerNotification) and isinstance(
                        message.root, types.ToolListChangedNotification
                    ):
                        events_b.put_nowait("list_changed")

                # Connect client A, register its session via list_tools, then disconnect it.
                async with (
                    streamable_http_client(server.url) as (read_a, write_a, _),
                    ClientSession(read_a, write_a) as session_a,
                ):
                    await session_a.initialize()
                    await session_a.list_tools()

                # Client A is now closed. Connect client B and verify live updates still arrive.
                async with (
                    streamable_http_client(server.url) as (read_b, write_b, _),
                    ClientSession(
                        read_b, write_b, message_handler=on_message_b
                    ) as session_b,
                ):
                    await session_b.initialize()
                    initial = await session_b.list_tools()
                    self.assertIn("initial-skill", initial.tools[0].description or "")

                    # 1. Add a skill + an invalid skill -> list_changed, invalid logged once
                    (root / "bad-once").mkdir()
                    write_skill(root, "added-skill", "Freshly added.")
                    self.assertEqual(
                        await asyncio.wait_for(events_b.get(), 10), "list_changed"
                    )
                    after_add = await session_b.list_tools()
                    self.assertIn(
                        "- added-skill: Freshly added.",
                        after_add.tools[0].description or "",
                    )

                    # 2. Edit a skill's description -> list_changed notification
                    write_skill(root, "added-skill", "Edited description.")
                    self.assertEqual(
                        await asyncio.wait_for(events_b.get(), 10), "list_changed"
                    )
                    after_edit = await session_b.list_tools()
                    self.assertIn(
                        "- added-skill: Edited description.",
                        after_edit.tools[0].description or "",
                    )

                    # 3. Remove a skill -> list_changed notification
                    shutil.rmtree(root / "added-skill")
                    self.assertEqual(
                        await asyncio.wait_for(events_b.get(), 10), "list_changed"
                    )
                    after_remove = await session_b.list_tools()
                    self.assertNotIn(
                        "added-skill", after_remove.tools[0].description or ""
                    )
                    self.assertIn(
                        "initial-skill", after_remove.tools[0].description or ""
                    )
                    # Invalid skill was polled across 3 cycles but logged only once
                    self.assertEqual(server.stderr.count("skipping 'bad-once'"), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
