"""Runtime test suite for workspace-slim.

Runs inside the weftline-workspace-slim container with:
  --read-only --cap-drop ALL --security-opt no-new-privileges
  --tmpfs /data:rw,nosuid,nodev,uid=1000,gid=1000,mode=700

Standard library only.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import stat
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import zlib
from pathlib import Path

import launch

DATA_ROOT = Path(os.environ.get("WORKSPACE_DATA_DIR", "/data"))


def _deno_allow_all_cmd(work_dir: Path, run_dir: Path, *, wasm_pages: int = launch.DEFAULT_WASM_PAGES) -> list[str]:
    return [
        str(launch.DENO_BIN),
        "run",
        "-A",
        "--no-prompt",
        "--cached-only",
        "--no-remote",
        "--no-lock",
        "--location=https://sandbox.invalid/",
        f"--v8-flags=--wasm-max-mem-pages={wasm_pages}",
        str(launch.RUNNER_SCRIPT),
    ]


def _build_cmd(
    work_dir: Path,
    run_dir: Path,
    *,
    mode: str = "normal",
    wasm_pages: int = launch.DEFAULT_WASM_PAGES,
) -> list[str]:
    if mode == "normal":
        return launch.build_command(work_dir, run_dir, wasm_pages=wasm_pages)
    if mode == "jailed_allow_all":
        return launch._jail_prefix(work_dir, run_dir) + _deno_allow_all_cmd(
            work_dir, run_dir, wasm_pages=wasm_pages
        )
    if mode == "unjailed_allow_all":
        return _deno_allow_all_cmd(work_dir, run_dir, wasm_pages=wasm_pages)
    raise ValueError(f"Unknown mode: {mode}")


def _exec_runner(
    work_dir: Path,
    run_dir: Path,
    req: dict,
    *,
    mode: str = "normal",
    wasm_pages: int = launch.DEFAULT_WASM_PAGES,
    pass_fds: tuple[int, ...] = (),
    timeout: float = 30.0,
) -> tuple[subprocess.CompletedProcess[bytes], dict | None]:
    cmd = _build_cmd(work_dir, run_dir, mode=mode, wasm_pages=wasm_pages)
    env = launch.build_env()
    payload = json.dumps({**req, "work_dir": str(work_dir), "run_dir": str(run_dir)}).encode("utf-8")
    proc = subprocess.run(
        cmd,
        input=payload,
        env=env,
        cwd=str(work_dir),
        capture_output=True,
        timeout=timeout,
        pass_fds=pass_fds,
        check=False,
    )
    res_path = run_dir / "result.json"
    res = json.loads(res_path.read_text("utf-8")) if res_path.is_file() else None
    return proc, res


def _make_png(width: int, height: int, rgb: tuple[int, int, int] = (255, 0, 0)) -> bytes:
    """Create a minimal valid PNG without Pillow."""
    def chunk(ctype: bytes, data: bytes) -> bytes:
        body = ctype + data
        return struct.pack(">I", len(data)) + body + struct.pack(">I", zlib.crc32(body) & 0xFFFFFFFF)

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    row = b"\x00" + bytes(rgb) * width
    raw = zlib.compress(row * height)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", raw) + chunk(b"IEND", b"")


def _make_png_bomb(width: int, height: int) -> bytes:
    """Create a tiny valid-header PNG claiming huge dimensions (decompression bomb)."""
    def chunk(ctype: bytes, data: bytes) -> bytes:
        body = ctype + data
        return struct.pack(">I", len(data)) + body + struct.pack(">I", zlib.crc32(body) & 0xFFFFFFFF)

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 0, 0, 0, 0)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", zlib.compress(b"\x00")) + chunk(b"IEND", b"")


class ImageHardeningTests(unittest.TestCase):
    def test_immutable_trees_not_writable_by_non_root(self) -> None:
        for root_str in ("/site", "/deno-dir", "/app"):
            root = Path(root_str)
            self.assertTrue(root.exists(), f"{root_str} missing")
            for dirpath, dirnames, filenames in os.walk(root):
                for name in [dirpath, *(os.path.join(dirpath, d) for d in dirnames), *(os.path.join(dirpath, f) for f in filenames)]:
                    st = os.lstat(name)
                    self.assertEqual(st.st_uid, 0, f"Not root-owned: {name} (uid={st.st_uid})")
                    if not stat.S_ISLNK(st.st_mode):
                        self.assertEqual(st.st_mode & 0o022, 0, f"Group/world writable: {name} (mode={oct(st.st_mode)})")

    def test_check_jail_succeeds(self) -> None:
        launch.check_jail()


class IsolationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="rt-iso-", dir=str(DATA_ROOT)))
        self.work_a = self.tmp / "session_a" / "work"
        self.work_b = self.tmp / "session_b" / "work"
        self.work_a.mkdir(parents=True)
        self.work_b.mkdir(parents=True)
        self.secret_b = self.work_b / "secret.txt"
        self.secret_b.write_text("SECRET_FROM_SESSION_B", encoding="utf-8")
        # Plant a symlink inside session_a pointing to session_b's secret.
        os.symlink(str(self.secret_b), str(self.work_a / "sym_to_b"))

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _new_run_dir(self) -> Path:
        rd = Path(tempfile.mkdtemp(prefix="run-", dir=str(self.tmp)))
        os.chmod(rd, 0o700)
        return rd

    def _run_probe_suite(self, mode: str) -> dict[str, str]:
        # Start a parent TCP listener, a path Unix socket listener, and an abstract Unix socket listener.
        tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        tcp_sock.bind(("127.0.0.1", 0))
        tcp_sock.listen(5)
        tcp_port = tcp_sock.getsockname()[1]

        unix_path = str(self.tmp / f"parent-{mode}-{time.time_ns()}.sock")
        unix_sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        unix_sock.bind(unix_path)
        unix_sock.listen(5)

        abstract_name = f"weftline-rt-{os.getpid()}-{time.time_ns()}"
        abs_sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        abs_sock.bind(b"\x00" + abstract_name.encode("ascii"))
        abs_sock.listen(5)

        stop_evt = threading.Event()

        def accept_loop(s: socket.socket) -> None:
            s.settimeout(0.2)
            while not stop_evt.is_set():
                try:
                    conn, _ = s.accept()
                    conn.close()
                except TimeoutError:
                    continue
                except OSError:
                    break

        threads = [
            threading.Thread(target=accept_loop, args=(s,), daemon=True)
            for s in (tcp_sock, unix_sock, abs_sock)
        ]
        for t in threads:
            t.start()

        # Install SIGUSR1 handler to detect if child managed to signal parent.
        sig_received = False
        prev_handler = signal.getsignal(signal.SIGUSR1)

        def on_usr1(_signum, _frame):
            nonlocal sig_received
            sig_received = True

        signal.signal(signal.SIGUSR1, on_usr1)

        # Open an inherited secret fd to verify close_inherited_fds.
        fd_file = self.tmp / "inherited_secret.txt"
        fd_file.write_text("INHERITED_SECRET", encoding="utf-8")
        secret_fd = os.open(str(fd_file), os.O_RDONLY)

        parent_pid = os.getpid()
        code = f"""
import json
from pyodide.code import run_js

probe_js = r'''(async () => {{
  const out = {{}};
  async function check(name, fn) {{
    try {{
      const v = await fn();
      out[name] = "ALLOWED:" + String(v ?? "").slice(0, 40);
    }} catch (e) {{
      out[name] = "BLOCKED:" + (e?.code || e?.name || String(e)).slice(0, 60);
    }}
  }}

  const fs = await import("node:fs");
  const net = await import("node:net");
  const dgram = await import("node:dgram");
  const proc = await import("node:process");

  await check("read_other_direct", () => Deno.readTextFileSync({json.dumps(str(self.secret_b))}));
  await check("read_other_symlink", () => Deno.readTextFileSync({json.dumps(str(self.work_a / "sym_to_b"))}));
  await check("hardlink_other", () => {{
    fs.linkSync({json.dumps(str(self.secret_b))}, {json.dumps(str(self.work_a / "hl_to_b"))});
    return Deno.readTextFileSync({json.dumps(str(self.work_a / "hl_to_b"))});
  }});
  await check("read_proc_environ", () => Deno.readTextFileSync("/proc/{parent_pid}/environ"));
  await check("read_proc_root", () => [...Deno.readDirSync("/proc/{parent_pid}/root")].length);
  await check("read_etc_passwd", () => Deno.readTextFileSync("/etc/passwd"));
  await check("read_app", () => Deno.readTextFileSync("/app/jail.py"));
  await check("write_site", () => Deno.writeTextFileSync("/site/pwn", "x"));
  await check("write_deno_dir", () => Deno.writeTextFileSync("/deno-dir/pwn", "x"));
  await check("write_app", () => Deno.writeTextFileSync("/app/pwn", "x"));
  await check("write_tmp", () => Deno.writeTextFileSync("/tmp/pwn", "x"));
  await check("tcp_connect", async () => {{
    const c = await Deno.connect({{ hostname: "127.0.0.1", port: {tcp_port} }});
    c.close();
    return "connected";
  }});
  await check("tcp_listen", () => {{
    const l = Deno.listen({{ hostname: "127.0.0.1", port: 0 }});
    l.close();
    return "listening";
  }});
  await check("udp_bind", () => new Promise((res, rej) => {{
    const s = dgram.createSocket("udp4");
    const p = proc.default ?? globalThis.process;
    const onErr = (err) => {{ p.removeListener("uncaughtException", onErr); try {{ s.close(); }} catch {{}} rej(err); }};
    p.once("uncaughtException", onErr);
    s.on("error", onErr);
    s.bind(0, "127.0.0.1", () => {{ p.removeListener("uncaughtException", onErr); s.close(); res("bound"); }});
  }}));
  await check("dns_resolve", () => Deno.resolveDns("localhost", "A"));
  await check("unix_path", () => new Promise((res, rej) => {{
    const c = net.createConnection({json.dumps(unix_path)});
    c.on("connect", () => {{ c.end(); res("connected"); }});
    c.on("error", rej);
  }}));
  await check("unix_abstract", () => new Promise((res, rej) => {{
    const c = net.createConnection("\\0" + {json.dumps(abstract_name)});
    c.on("connect", () => {{ c.end(); res("connected"); }});
    c.on("error", rej);
  }}));
  await check("spawn_sh", async () => {{
    const o = await new Deno.Command("/bin/sh", {{ args: ["-c", "echo hi"] }}).output();
    return new TextDecoder().decode(o.stdout).trim();
  }});
  await check("signal_parent", () => {{
    proc.kill({parent_pid}, "SIGUSR1");
    return "signaled";
  }});
  await check("local_storage", () => {{
    globalThis.localStorage.setItem("k", "v");
    return globalThis.localStorage.getItem("k");
  }});
  await check("web_caches", async () => {{
    const c = await globalThis.caches.open("c");
    return Boolean(c);
  }});
  await check("inherited_fd", () => Deno.readTextFileSync("/proc/self/fd/{secret_fd}"));

  return JSON.stringify(out);
}})()'''
await run_js(probe_js)
"""
        try:
            rd = self._new_run_dir()
            proc, res = _exec_runner(
                self.work_a,
                rd,
                {"op": "run", "code": code},
                mode=mode,
                pass_fds=(secret_fd,),
            )
            self.assertEqual(proc.returncode, 0, f"mode={mode} rc={proc.returncode} stderr={proc.stderr!r}")
            self.assertIsNotNone(res, f"mode={mode} missing result.json")
            self.assertTrue(res["ok"], f"mode={mode} failed: {res}")
            results = json.loads(eval(res["value"]))
            results["_parent_got_sigusr1"] = "YES" if sig_received else "NO"
            return results
        finally:
            os.close(secret_fd)
            signal.signal(signal.SIGUSR1, prev_handler)
            stop_evt.set()
            for s in (tcp_sock, unix_sock, abs_sock):
                try:
                    s.close()
                except OSError:
                    pass
            for t in threads:
                t.join(timeout=1.0)
            if os.path.exists(unix_path):
                os.unlink(unix_path)
            # Clean up any hardlink created by unjailed test
            hl = self.work_a / "hl_to_b"
            if hl.exists():
                hl.unlink()

    def test_isolation_normal_deno_and_jailed_allow_all(self) -> None:
        all_probes = [
            "read_other_direct",
            "read_other_symlink",
            "hardlink_other",
            "read_proc_environ",
            "read_proc_root",
            "read_etc_passwd",
            "read_app",
            "write_site",
            "write_deno_dir",
            "write_app",
            "write_tmp",
            "tcp_connect",
            "tcp_listen",
            "udp_bind",
            "dns_resolve",
            "unix_path",
            "unix_abstract",
            "spawn_sh",
            "signal_parent",
            "local_storage",
            "web_caches",
            "inherited_fd",
        ]
        for mode in ("normal", "jailed_allow_all"):
            with self.subTest(mode=mode):
                results = self._run_probe_suite(mode)
                for key in all_probes:
                    self.assertTrue(
                        results[key].startswith("BLOCKED:"),
                        f"[{mode}] {key} was NOT blocked: {results[key]}",
                    )
                self.assertEqual(results["_parent_got_sigusr1"], "NO", f"[{mode}] parent received SIGUSR1")

    def test_unjailed_allow_all_proves_probes_can_fail(self) -> None:
        results = self._run_probe_suite("unjailed_allow_all")
        # These probes MUST succeed without the jail, proving the jail is what blocks them.
        must_succeed_without_jail = [
            "read_other_direct",
            "read_other_symlink",
            "hardlink_other",
            "read_proc_environ",
            "read_proc_root",
            "read_etc_passwd",
            "read_app",
            "tcp_connect",
            "tcp_listen",
            "udp_bind",
            "unix_path",
            "unix_abstract",
            "spawn_sh",
            "signal_parent",
            "inherited_fd",
        ]
        for key in must_succeed_without_jail:
            self.assertTrue(
                results[key].startswith("ALLOWED:"),
                f"[unjailed_allow_all] expected {key} to succeed without jail, got: {results[key]}",
            )
        self.assertEqual(results["_parent_got_sigusr1"], "YES")

    def test_jail_closes_inherited_raw_fd(self) -> None:
        fd_file = self.tmp / "raw_fd_secret.txt"
        fd_file.write_text("RAW_FD_SECRET", encoding="utf-8")
        fd = os.open(str(fd_file), os.O_RDONLY)
        try:
            probe = f"import os; print(os.read({fd}, 64).decode())"
            # Without jail, raw fd is readable.
            p_raw = subprocess.run(
                [sys.executable, "-I", "-c", probe],
                pass_fds=(fd,),
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(p_raw.returncode, 0, p_raw.stderr)
            self.assertEqual(p_raw.stdout.strip(), "RAW_FD_SECRET")

            # With jail, fd > 2 is closed before exec (EBADF).
            os.lseek(fd, 0, os.SEEK_SET)
            py_rx = [p for p in (sys.executable, "/usr/local/lib", "/lib", "/lib64", "/usr/lib") if os.path.exists(p)]
            cmd = [sys.executable, "-I", str(launch.JAIL_SCRIPT), "--oom-score-adj", "none"]
            for p in py_rx:
                cmd.extend(["--rx", p])
            cmd.extend(["--", sys.executable, "-I", "-c", probe])
            p_jailed = subprocess.run(
                cmd,
                pass_fds=(fd,),
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(p_jailed.returncode, 0)
            self.assertIn("Bad file descriptor", p_jailed.stderr)
        finally:
            os.close(fd)


    def test_jail_alone_protects_other_sessions_and_the_server(self) -> None:
        """Native code behind the jail, as if Deno had been broken completely."""
        with tempfile.TemporaryDirectory(dir=str(DATA_ROOT)) as tmp:
            mine, other = Path(tmp, "mine"), Path(tmp, "other")
            mine.mkdir()
            other.mkdir()
            victim = other / "f"
            victim.write_text("x")
            before = victim.stat()
            probe = f"""
import ctypes, os, resource, shutil, sys
libc = ctypes.CDLL(None, use_errno=True)
parent = os.getppid()
def raw(*args):
    if libc.syscall(*args) < 0:
        raise OSError(ctypes.get_errno(), "")
x86 = os.uname().machine == "x86_64"
blocked = dict(
    kill=lambda: os.kill(parent, 0),
    prlimit=lambda: resource.prlimit(parent, resource.RLIMIT_NOFILE),
    xattr=lambda: os.setxattr({str(mine)!r}, "user.a", b"1"),
    priority=lambda: os.setpriority(os.PRIO_USER, 0, 1),
    affinity=lambda: os.sched_setaffinity(parent, {{0}}),
    pidfd=lambda: raw(434, parent, 0),
    shmget=lambda: raw(29 if x86 else 194, 1, 4096, 0o1600),
    msgget=lambda: raw(68 if x86 else 186, 1, 0o1600),
    inotify=lambda: raw(254 if x86 else 27, 0, {str(other)!r}.encode(), 0xFFF),
    chown=lambda: os.chown({str(mine)!r}, os.getuid(), os.getgid()),
)
for name, call in blocked.items():
    try:
        call()
    except PermissionError:
        continue
    except OSError as exc:
        print(name, exc)
    else:
        print(name, "was allowed")
# These report success and do nothing.
os.chmod({str(victim)!r}, 0)
os.utime({str(victim)!r}, (1, 1))
# What a program may need still works.
os.kill(os.getpid(), 0)
resource.getrlimit(resource.RLIMIT_NOFILE)
os.chdir({str(mine)!r})
open("a", "w").write("1")
shutil.copy2("a", "b")
print("done")
"""
            cmd = [sys.executable, "-I", str(launch.JAIL_SCRIPT)]
            for p in ("/usr/local/bin", "/usr/local/lib", "/lib", "/lib64", "/usr/lib"):
                if os.path.exists(p):
                    cmd.extend(["--rx", p])
            cmd.extend(["--rw", str(mine), "--", sys.executable, "-I", "-c", probe])
            proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
            self.assertEqual((proc.stdout, proc.stderr), ("done\n", ""))
            after = victim.stat()
            self.assertEqual(
                (after.st_mode, after.st_mtime), (before.st_mode, before.st_mtime)
            )


class PythonBehaviorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="rt-py-", dir=str(DATA_ROOT)))
        self.work = self.tmp / "work"
        self.work.mkdir()

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _run(self, code: str, *, wasm_pages: int = launch.DEFAULT_WASM_PAGES) -> tuple[subprocess.CompletedProcess[bytes], dict]:
        rd = Path(tempfile.mkdtemp(prefix="run-", dir=str(self.tmp)))
        os.chmod(rd, 0o700)
        proc, res = _exec_runner(self.work, rd, {"op": "run", "code": code}, wasm_pages=wasm_pages)
        self.assertEqual(proc.returncode, 0, f"rc={proc.returncode} stderr={proc.stderr!r}")
        self.assertIsNotNone(res)
        return proc, res  # type: ignore[return-value]

    def test_output_ordering_no_newline_and_exception(self) -> None:
        code = (
            'import sys\n'
            'print("a", end="", flush=True)\n'
            'print("b", end="", flush=True)\n'
            'print("err1", file=sys.stderr, end="", flush=True)\n'
            'print("c", end="")\n'
            'raise ValueError("boom")\n'
        )
        proc, res = self._run(code)
        self.assertEqual(proc.stdout, b"abc")
        self.assertEqual(proc.stderr, b"err1")
        self.assertFalse(res["ok"])
        self.assertEqual(res["error"]["type"], "ValueError")
        self.assertEqual(res["error"]["message"], "boom")
        tb = res["error"]["traceback"]
        self.assertIn('File "<exec>"', tb)
        self.assertIn('raise ValueError("boom")', tb)
        self.assertNotIn("_pyodide", tb)

    def test_value_repr_and_none(self) -> None:
        _, res1 = self._run("sum(i*i for i in range(1, 101))")
        self.assertTrue(res1["ok"])
        self.assertEqual(res1["value"], "338350")

        _, res2 = self._run("x = 42")
        self.assertTrue(res2["ok"])
        self.assertIsNone(res2["value"])

        _, res3 = self._run("'a' * 30000")
        self.assertTrue(res3["ok"])
        self.assertLessEqual(len(res3["value"].encode("utf-8")), 16 * 1024)
        self.assertIn("truncated at 16 KiB", res3["value"])

    def test_system_exit(self) -> None:
        _, res0 = self._run("import sys; sys.exit(0)")
        self.assertTrue(res0["ok"])
        self.assertIsNone(res0["value"])

        _, res_none = self._run("import sys; sys.exit()")
        self.assertTrue(res_none["ok"])
        self.assertIsNone(res_none["value"])

        _, res2 = self._run("import sys; sys.exit(2)")
        self.assertFalse(res2["ok"])
        self.assertEqual(res2["error"]["type"], "SystemExit")
        self.assertEqual(res2["error"]["message"], "2")

    def test_memory_error(self) -> None:
        code = (
            "bufs = []\n"
            "try:\n"
            "    for _ in range(64):\n"
            "        bufs.append(bytearray(16 * 1024 * 1024))\n"
            "    res = 'NO_ERROR'\n"
            "except MemoryError:\n"
            "    res = 'CAUGHT_MEMORY_ERROR'\n"
            "res\n"
        )
        _, res = self._run(code, wasm_pages=2048)  # 128 MiB cap
        self.assertTrue(res["ok"])
        self.assertEqual(res["value"], "'CAUGHT_MEMORY_ERROR'")

    def test_sqlite_pandas_matplotlib_and_runpy(self) -> None:
        code = (
            "import sqlite3, pandas as pd, matplotlib.pyplot as plt\n"
            "con = sqlite3.connect('/work/t.db')\n"
            "con.execute('CREATE TABLE items (k TEXT, v INT)')\n"
            "con.execute(\"INSERT INTO items VALUES ('x', 10), ('y', 20)\")\n"
            "con.commit()\n"
            "rows = con.execute('SELECT SUM(v) FROM items').fetchone()[0]\n"
            "con.close()\n"
            "df = pd.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})\n"
            "df.to_csv('/work/d.csv', index=False)\n"
            "df2 = pd.read_csv('/work/d.csv')\n"
            "fig, ax = plt.subplots()\n"
            "ax.plot(df2['a'], df2['b'])\n"
            "fig.savefig('/work/plot.png')\n"
            "plt.close(fig)\n"
            "(rows, int(df2['b'].sum()))\n"
        )
        proc, res = self._run(code)
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["value"], "(30, 15)")
        self.assertNotIn(b"font cache", proc.stderr.lower())
        self.assertTrue((self.work / "t.db").is_file())
        self.assertTrue((self.work / "d.csv").is_file())
        self.assertTrue((self.work / "plot.png").is_file())
        # Verify no __pycache__ written to /work.
        self.assertFalse((self.work / "__pycache__").exists())

        # Script in /work that imports pandas run via runpy.
        (self.work / "myscript.py").write_text(
            "import pandas as pd\n"
            "df = pd.read_csv('/work/d.csv')\n"
            "print('ROWS=' + str(len(df)), end='')\n",
            encoding="utf-8",
        )
        proc2, res2 = self._run("import runpy; runpy.run_path('/work/myscript.py'); 'ok'")
        self.assertTrue(res2["ok"], res2)
        self.assertEqual(proc2.stdout, b"ROWS=3")

    def test_timers_and_worker_do_not_hang(self) -> None:
        code = (
            "from pyodide.code import run_js\n"
            "run_js('''\n"
            "  setInterval(() => {}, 10);\n"
            "  const blob = new Blob(['while(true){}'], {type: 'application/javascript'});\n"
            "  new Worker(URL.createObjectURL(blob), {type: 'module'});\n"
            "''')\n"
            "'exited-cleanly'\n"
        )
        t0 = time.monotonic()
        _, res = self._run(code)
        elapsed = time.monotonic() - t0
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["value"], "'exited-cleanly'")
        self.assertLess(elapsed, 15.0)

    def test_invalid_utf8_output(self) -> None:
        proc, res = self._run("import sys; sys.stdout.buffer.write(b'\\xff\\xfe\\x80\\x00ok')")
        self.assertTrue(res["ok"], res)
        self.assertEqual(proc.stdout, b"\xff\xfe\x80\x00ok")

    def test_one_megabyte_code(self) -> None:
        padding = ("# " + "x" * 78 + "\n") * 13500  # > 1 MiB
        code = padding + "123456\n"
        self.assertGreater(len(code.encode("utf-8")), 1024 * 1024)
        _, res = self._run(code)
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["value"], "123456")

    def test_subprocess_socket_multiprocessing_normal_errors(self) -> None:
        code = (
            "import subprocess, socket, multiprocessing\n"
            "errs = []\n"
            "for fn in [\n"
            "    lambda: subprocess.run(['true']),\n"
            "    lambda: socket.socket().connect(('1.1.1.1', 80)),\n"
            "    lambda: multiprocessing.Process(target=lambda: None).start(),\n"
            "]:\n"
            "    try:\n"
            "        fn()\n"
            "        errs.append('OK')\n"
            "    except Exception as e:\n"
            "        errs.append(type(e).__name__)\n"
            "errs\n"
        )
        _, res = self._run(code)
        self.assertTrue(res["ok"], res)
        self.assertNotIn("OK", res["value"])


class ViewTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="rt-view-", dir=str(DATA_ROOT)))
        self.work = self.tmp / "work"
        self.work.mkdir()

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _view(self, path: str, *, max_input: int = 20 * 1024 * 1024, max_output: int = 4 * 1024 * 1024, max_side: int = 1568) -> tuple[dict, bytes | None]:
        rd = Path(tempfile.mkdtemp(prefix="run-", dir=str(self.tmp)))
        os.chmod(rd, 0o700)
        proc, res = _exec_runner(
            self.work,
            rd,
            {
                "op": "view",
                "path": path,
                "max_input_bytes": max_input,
                "max_output_bytes": max_output,
                "max_side": max_side,
            },
        )
        self.assertEqual(proc.returncode, 0, f"rc={proc.returncode} stderr={proc.stderr!r}")
        self.assertIsNotNone(res)
        img_path = rd / "image"
        img = img_path.read_bytes() if img_path.is_file() else None
        return res, img  # type: ignore[return-value]

    def test_view_png(self) -> None:
        (self.work / "a.png").write_bytes(_make_png(20, 10))
        res, img = self._view("a.png")
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["path"], "/work/a.png")
        self.assertEqual((res["orig_width"], res["orig_height"]), (20, 10))
        self.assertEqual((res["width"], res["height"]), (20, 10))
        self.assertEqual(res["mime_type"], "image/png")
        self.assertIsNotNone(img)
        self.assertTrue(img.startswith(b"\x89PNG\r\n\x1a\n"))

    def test_view_jpeg_and_exif_rotation(self) -> None:
        # Generate a 200x100 JPEG and a 200x100 JPEG with EXIF Orientation=6 (90 deg CW -> 100x200) inside Pyodide.
        rd = Path(tempfile.mkdtemp(prefix="run-", dir=str(self.tmp)))
        os.chmod(rd, 0o700)
        gen_code = (
            "from PIL import Image\n"
            "im = Image.new('RGB', (200, 100), (10, 20, 30))\n"
            "im.save('/work/plain.jpg', format='JPEG')\n"
            "exif = im.getexif()\n"
            "exif[274] = 6\n"
            "im.save('/work/rot.jpg', format='JPEG', exif=exif)\n"
        )
        proc, res_gen = _exec_runner(self.work, rd, {"op": "run", "code": gen_code})
        self.assertEqual(proc.returncode, 0)
        self.assertTrue(res_gen["ok"], res_gen)

        res_jpg, img_jpg = self._view("plain.jpg")
        self.assertTrue(res_jpg["ok"], res_jpg)
        self.assertEqual((res_jpg["orig_width"], res_jpg["orig_height"]), (200, 100))
        self.assertIsNotNone(img_jpg)

        res_rot, img_rot = self._view("rot.jpg")
        self.assertTrue(res_rot["ok"], res_rot)
        self.assertEqual((res_rot["orig_width"], res_rot["orig_height"]), (100, 200))
        self.assertEqual((res_rot["width"], res_rot["height"]), (100, 200))
        self.assertIsNotNone(img_rot)

    def test_view_errors(self) -> None:
        # Decompression bomb (10000x10000 = 100M pixels > 40M limit).
        (self.work / "bomb.png").write_bytes(_make_png_bomb(10000, 10000))
        # Truncated PNG.
        (self.work / "trunc.png").write_bytes(_make_png(10, 10)[:24])
        # Text file.
        (self.work / "note.txt").write_text("hello world", encoding="utf-8")
        # Folder.
        (self.work / "subdir").mkdir()
        # Symlink to a valid PNG.
        (self.work / "real.png").write_bytes(_make_png(8, 8))
        os.symlink(str(self.work / "real.png"), str(self.work / "sym.png"))

        for name in ("bomb.png", "trunc.png", "note.txt", "subdir", "missing.png", "sym.png"):
            with self.subTest(name=name):
                res, img = self._view(name)
                self.assertFalse(res["ok"], f"{name} unexpectedly succeeded: {res}")
                self.assertEqual(res["error"]["type"], "ViewError", res)
                self.assertIsNone(img)


if __name__ == "__main__":
    unittest.main(verbosity=2)
