"""Build the jailed Deno command, clean environment, and startup self-check.

Standard library only. Imported by sandbox.py and test_runtime.py.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

APP_DIR = Path("/app")
JAIL_SCRIPT = APP_DIR / "jail.py"
RUNNER_SCRIPT = APP_DIR / "runner.ts"
DENO_BIN = Path("/usr/local/bin/deno")
PYTHON_BIN = Path(sys.executable)

SITE_DIR = Path("/site")
DENO_DIR = Path("/deno-dir")

# Smallest Landlock path lists needed by Deno + Pyodide.
# Tuned empirically inside the python:3.12-slim-bookworm image.
DENO_RX_PATHS: tuple[str, ...] = (
    str(DENO_BIN),
    "/lib",
    "/lib64",
    "/usr/lib",
)
DENO_RO_PATHS: tuple[str, ...] = (
    str(SITE_DIR),
    str(DENO_DIR),
    str(RUNNER_SCRIPT),
    "/dev/urandom",
)
DENO_RW_EXTRA_PATHS: tuple[str, ...] = (
    "/dev/null",
)

DEFAULT_FSIZE_BYTES = 256 * 1024 * 1024
DEFAULT_WASM_PAGES = 12288  # 768 MiB (12288 * 64 KiB)


def _existing(paths: tuple[str, ...]) -> list[str]:
    return [p for p in paths if os.path.exists(p)]


def _jail_prefix(
    work_dir: Path,
    run_dir: Path,
    *,
    fsize_bytes: int = DEFAULT_FSIZE_BYTES,
) -> list[str]:
    argv = [
        str(PYTHON_BIN),
        "-I",
        str(JAIL_SCRIPT),
        "--fsize",
        str(fsize_bytes),
    ]
    for p in _existing(DENO_RX_PATHS):
        argv.extend(["--rx", p])
    for p in _existing(DENO_RO_PATHS):
        argv.extend(["--ro", p])
    for p in (str(work_dir), str(run_dir), *_existing(DENO_RW_EXTRA_PATHS)):
        argv.extend(["--rw", p])
    argv.append("--")
    return argv


def _deno_command(
    work_dir: Path,
    run_dir: Path,
    *,
    wasm_pages: int = DEFAULT_WASM_PAGES,
) -> list[str]:
    allow_read = ",".join([str(SITE_DIR), str(DENO_DIR), str(work_dir), str(run_dir)])
    allow_write = ",".join([str(work_dir), str(run_dir)])
    return [
        str(DENO_BIN),
        "run",
        "--no-prompt",
        "--cached-only",
        "--no-remote",
        "--no-lock",
        "--location=https://sandbox.invalid/",
        f"--allow-read={allow_read}",
        f"--allow-write={allow_write}",
        f"--v8-flags=--wasm-max-mem-pages={wasm_pages}",
        str(RUNNER_SCRIPT),
    ]


def build_command(
    work_dir: Path,
    run_dir: Path,
    *,
    wasm_pages: int = DEFAULT_WASM_PAGES,
    fsize_bytes: int = DEFAULT_FSIZE_BYTES,
) -> list[str]:
    """Return the full jailed argv for a single sandbox execution."""
    return _jail_prefix(work_dir, run_dir, fsize_bytes=fsize_bytes) + _deno_command(
        work_dir, run_dir, wasm_pages=wasm_pages
    )


def build_env() -> dict[str, str]:
    """Return the complete environment for the jailed process; nothing is inherited."""
    return {
        "DENO_DIR": str(DENO_DIR),
        "HOME": "/nonexistent",
        "PATH": "/usr/local/bin",
        "NO_COLOR": "1",
        "MPLBACKEND": "Agg",
        "XDG_CACHE_HOME": "/nonexistent",
    }


def check_jail() -> None:
    """Run a real probe through jail.py; raise RuntimeError if Landlock or seccomp fails."""
    if not JAIL_SCRIPT.is_file():
        raise RuntimeError(f"jail.py not found at {JAIL_SCRIPT}")

    probe_code = (
        "import errno, socket, sys\n"
        # 1. Landlock must deny reading /app/jail.py (not in --ro/--rx/--rw).
        "try:\n"
        "    open('/app/jail.py', 'rb').close()\n"
        "except PermissionError:\n"
        "    pass\n"
        "else:\n"
        "    sys.stderr.write('Landlock failed to block reading /app/jail.py\\n')\n"
        "    sys.exit(2)\n"
        # 2. seccomp must deny AF_INET sockets.
        "try:\n"
        "    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)\n"
        "    s.close()\n"
        "except OSError as exc:\n"
        "    if exc.errno not in (errno.EACCES, errno.EPERM):\n"
        "        sys.stderr.write(f'Unexpected errno for AF_INET: {exc}\\n')\n"
        "        sys.exit(3)\n"
        "else:\n"
        "    sys.stderr.write('seccomp failed to block AF_INET socket\\n')\n"
        "    sys.exit(4)\n"
        # 3. seccomp must still allow AF_UNIX sockets (Deno uses them internally).
        "s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n"
        "s.close()\n"
        "sys.stdout.write('JAIL_OK\\n')\n"
    )

    py_rx = _existing(
        (
            str(PYTHON_BIN),
            "/usr/local/lib",
            "/lib",
            "/lib64",
            "/usr/lib",
        )
    )
    argv = [str(PYTHON_BIN), "-I", str(JAIL_SCRIPT), "--oom-score-adj", "none"]
    for p in py_rx:
        argv.extend(["--rx", p])
    for p in _existing(("/dev/urandom",)):
        argv.extend(["--ro", p])
    for p in _existing(("/dev/null",)):
        argv.extend(["--rw", p])
    argv.extend(["--", str(PYTHON_BIN), "-I", "-c", probe_code])

    try:
        proc = subprocess.run(
            argv,
            env={"PATH": "/usr/local/bin", "HOME": "/nonexistent"},
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
    except Exception as exc:
        raise RuntimeError(f"Jail self-check failed to execute: {exc}") from exc

    if proc.returncode != 0 or proc.stdout.strip() != "JAIL_OK":
        detail = (proc.stderr or proc.stdout or "").strip()
        raise RuntimeError(
            f"Jail self-check failed (exit={proc.returncode}): {detail}"
        )
