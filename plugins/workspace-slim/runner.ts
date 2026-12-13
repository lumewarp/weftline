import { loadPyodide } from "npm:pyodide@314.0.8";

// Capture trusted references before any user code can execute or mutate globals.
const denoExit = Deno.exit.bind(Deno);
const writeFileSync = Deno.writeFileSync.bind(Deno);
const lstatSync = Deno.lstatSync.bind(Deno);
const stdinRead = Deno.stdin.read.bind(Deno.stdin);
const stdoutWriteSync = Deno.stdout.writeSync.bind(Deno.stdout);
const stderrWriteSync = Deno.stderr.writeSync.bind(Deno.stderr);
const jsonParse = JSON.parse;
const jsonStringify = JSON.stringify;
const enc = new TextEncoder();
const dec = new TextDecoder();

// Remove web storage globals to prevent any cross-run storage channel.
for (const key of ["localStorage", "sessionStorage", "caches", "indexedDB"]) {
  try {
    Reflect.deleteProperty(globalThis, key);
  } catch {
    // Ignore if non-configurable.
  }
}

const EMPTY_LOCK =
  '{"info":{"abi_version":"2026_0","arch":"wasm32","platform":"emscripten_5_0_3","version":"314.0.8","python":"3.14.2"},"packages":{}}';

function writeAll(writer: (p: Uint8Array) => number, data: Uint8Array): void {
  let offset = 0;
  while (offset < data.length) {
    const n = writer(data.subarray(offset));
    if (n <= 0) break;
    offset += n;
  }
}

async function readAllStdin(): Promise<Uint8Array> {
  const chunks: Uint8Array[] = [];
  let total = 0;
  const buf = new Uint8Array(65536);
  while (true) {
    const n = await stdinRead(buf);
    if (n === null) break;
    const copy = buf.slice(0, n);
    chunks.push(copy);
    total += n;
  }
  const out = new Uint8Array(total);
  let pos = 0;
  for (const c of chunks) {
    out.set(c, pos);
    pos += c.length;
  }
  return out;
}

function writeResult(resultPath: string, payload: string): void {
  const bytes = enc.encode(payload);
  writeFileSync(resultPath, bytes);
}

function errorPayload(type: string, message: string, tb?: string): string {
  return jsonStringify({
    ok: false,
    error: {
      type,
      message,
      traceback: tb ?? `${type}: ${message}`,
    },
  });
}

function resolveWorkPath(
  rawPath: string,
  workDir: string,
): { guestPath: string; hostPath: string } | { error: string } {
  if (!rawPath || typeof rawPath !== "string") {
    return { error: "Path must be a non-empty string" };
  }
  if (rawPath.includes("\0")) {
    return { error: "Path contains NUL byte" };
  }
  const isAbs = rawPath.startsWith("/");
  const parts = (isAbs ? rawPath : `/work/${rawPath}`).split("/");
  const norm: string[] = [];
  for (const part of parts) {
    if (!part || part === ".") continue;
    if (part === "..") {
      if (norm.length > 0) norm.pop();
    } else {
      norm.push(part);
    }
  }
  if (norm.length < 2 || norm[0] !== "work") {
    return { error: `Path must be inside /work: ${rawPath}` };
  }
  const relParts = norm.slice(1);
  const guestPath = "/" + norm.join("/");
  const base = workDir.endsWith("/") ? workDir.slice(0, -1) : workDir;

  // Walk every component with lstatSync to reject symlinks and non-regular targets.
  let cur = base;
  for (let i = 0; i < relParts.length; i++) {
    cur = `${cur}/${relParts[i]}`;
    let info: Deno.FileInfo;
    try {
      info = lstatSync(cur);
    } catch (e: any) {
      if (e?.name === "NotFound") {
        return { error: `File not found: ${guestPath}` };
      }
      return { error: `Cannot inspect ${guestPath}: ${e?.message ?? e}` };
    }
    if (info.isSymlink) {
      return { error: `Symlinks are not allowed: ${guestPath}` };
    }
    const isLast = i === relParts.length - 1;
    if (!isLast) {
      if (!info.isDirectory) {
        return { error: `Parent path is not a directory: ${guestPath}` };
      }
    } else {
      if (info.isDirectory) {
        return { error: `Path is a directory, not a regular file: ${guestPath}` };
      }
      if (!info.isFile) {
        return { error: `Path is not a regular file: ${guestPath}` };
      }
    }
  }

  return { guestPath, hostPath: cur };
}

const PY_BOOTSTRAP = `
import io
import json
import linecache
import os
import sys
import traceback
import warnings

os.chdir("/work")
if "/work" not in sys.path:
    sys.path.insert(0, "/work")
if "/site" not in sys.path:
    sys.path.append("/site")
sys.dont_write_bytecode = True
os.environ["MPLBACKEND"] = "Agg"
os.environ["MPLCONFIGDIR"] = "/site/.mplconfig"
# Matplotlib warns about its own call on every savefig in this build.
warnings.filterwarnings("ignore", message="The [xy] parameter as float was deprecated")

_MAX_FIELD_BYTES = 16 * 1024


def _trunc_16k(text):
    raw = text.encode("utf-8", errors="replace")
    if len(raw) <= _MAX_FIELD_BYTES:
        return text
    note = "\\n... (truncated at 16 KiB)"
    keep = _MAX_FIELD_BYTES - len(note.encode("utf-8"))
    return raw[:keep].decode("utf-8", errors="ignore") + note


def _user_traceback(exc):
    tb = exc.__traceback__
    while tb is not None:
        fname = tb.tb_frame.f_code.co_filename
        if fname == "<exec>" or fname.startswith("/work/"):
            break
        tb = tb.tb_next
    return "".join(traceback.format_exception(type(exc), exc, tb)).rstrip()


async def _runner_exec(code):
    from pyodide.code import eval_code_async

    linecache.cache["<exec>"] = (
        len(code),
        None,
        code.splitlines(True),
        "<exec>",
    )
    ns = {"__name__": "__main__"}
    try:
        val = await eval_code_async(code, globals=ns, filename="<exec>")
    except SystemExit as exc:
        if exc.code is None or exc.code == 0:
            return json.dumps({"ok": True, "value": None})
        msg = _trunc_16k(str(exc.code))
        tb = _trunc_16k(_user_traceback(exc))
        return json.dumps({
            "ok": False,
            "error": {"type": "SystemExit", "message": msg, "traceback": tb},
        })
    except BaseException as exc:
        msg = _trunc_16k(str(exc))
        tb = _trunc_16k(_user_traceback(exc))
        return json.dumps({
            "ok": False,
            "error": {"type": type(exc).__name__, "message": msg, "traceback": tb},
        })
    finally:
        for stream in (sys.stdout, sys.stderr):
            try:
                if stream is not None:
                    stream.flush()
            except Exception:
                pass

    if val is None:
        return json.dumps({"ok": True, "value": None})
    try:
        rep = repr(val)
    except BaseException as exc:
        msg = _trunc_16k(str(exc))
        tb = _trunc_16k(_user_traceback(exc))
        return json.dumps({
            "ok": False,
            "error": {"type": type(exc).__name__, "message": msg, "traceback": tb},
        })
    return json.dumps({"ok": True, "value": _trunc_16k(rep)})


def _runner_view(guest_path, max_input_bytes, max_output_bytes, max_side):
    def fail(msg):
        return (
            json.dumps({
                "ok": False,
                "error": {
                    "type": "ViewError",
                    "message": msg,
                    "traceback": f"ViewError: {msg}",
                },
            }),
            None,
        )

    try:
        st = os.stat(guest_path)
    except OSError as exc:
        return fail(f"Cannot open {guest_path}: {exc.strerror or exc}")

    if st.st_size > max_input_bytes:
        return fail(
            f"File is too large ({st.st_size} bytes; limit is {max_input_bytes} bytes): {guest_path}"
        )

    raw = bytearray()
    try:
        with open(guest_path, "rb") as fh:
            while True:
                want = min(65536, max_input_bytes - len(raw) + 1)
                chunk = fh.read(want)
                if not chunk:
                    break
                if len(raw) + len(chunk) > max_input_bytes:
                    return fail(
                        f"File grew past the {max_input_bytes}-byte limit while reading: {guest_path}"
                    )
                raw.extend(chunk)
    except OSError as exc:
        return fail(f"Cannot read {guest_path}: {exc.strerror or exc}")

    if not raw:
        return fail(f"File is empty, not an image: {guest_path}")

    from PIL import Image, ImageOps, UnidentifiedImageError

    Image.MAX_IMAGE_PIXELS = 40_000_000
    warnings.simplefilter("error", Image.DecompressionBombWarning)

    try:
        with Image.open(io.BytesIO(raw)) as im:
            if getattr(im, "n_frames", 1) > 1:
                im.seek(0)
            im = ImageOps.exif_transpose(im)
            im.load()
            orig_w, orig_h = im.size
            if max(orig_w, orig_h) > max_side:
                im.thumbnail((max_side, max_side), Image.Resampling.LANCZOS)
            sent_w, sent_h = im.size

            png_im = (
                im
                if im.mode in ("1", "L", "LA", "RGB", "RGBA", "P")
                else im.convert("RGB")
            )
            buf = io.BytesIO()
            png_im.save(buf, format="PNG")
            png_bytes = buf.getvalue()

            if len(png_bytes) <= min(1024 * 1024, max_output_bytes):
                out_bytes = png_bytes
                mime = "image/png"
            else:
                if im.mode in ("RGBA", "LA") or (
                    im.mode == "P" and "transparency" in im.info
                ):
                    rgba = im.convert("RGBA")
                    rgb = Image.new("RGB", rgba.size, (255, 255, 255))
                    rgb.paste(rgba, mask=rgba.split()[3])
                elif im.mode != "RGB":
                    rgb = im.convert("RGB")
                else:
                    rgb = im
                out_bytes = b""
                for q in (85, 70, 50, 30):
                    jbuf = io.BytesIO()
                    rgb.save(jbuf, format="JPEG", quality=q, optimize=True)
                    out_bytes = jbuf.getvalue()
                    if len(out_bytes) <= max_output_bytes:
                        break
                mime = "image/jpeg"
    except (Image.DecompressionBombError, Image.DecompressionBombWarning):
        return fail(
            f"Image is too large in pixel dimensions (decompression bomb limit): {guest_path}"
        )
    except UnidentifiedImageError:
        return fail(f"File is not a supported image: {guest_path}")
    except (OSError, ValueError, SyntaxError) as exc:
        return fail(f"Image could not be decoded ({exc}): {guest_path}")

    if len(out_bytes) > max_output_bytes:
        return fail(
            f"Re-encoded image ({len(out_bytes)} bytes) exceeds {max_output_bytes}-byte limit"
        )

    meta = json.dumps({
        "ok": True,
        "path": guest_path,
        "orig_width": orig_w,
        "orig_height": orig_h,
        "width": sent_w,
        "height": sent_h,
        "mime_type": mime,
    })
    return (meta, out_bytes)
`;

async function main(): Promise<void> {
  const rawReq = await readAllStdin();
  const req = jsonParse(dec.decode(rawReq));
  const workDir: string = req.work_dir;
  const runDir: string = req.run_dir;
  const resultPath = `${runDir}/result.json`;

  let payload: string;
  try {
    if (req.op === "view") {
      const checked = resolveWorkPath(req.path, workDir);
      if ("error" in checked) {
        writeResult(resultPath, errorPayload("ViewError", checked.error));
        denoExit(0);
      }

      const py = await loadPyodide({
        lockFileContents: EMPTY_LOCK,
        packageBaseUrl: "/site/",
      } as any);
      const FS = (py as any).FS;
      FS.mkdirTree("/work");
      (py as any).mountNodeFS("/work", workDir);
      FS.mkdirTree("/site");
      (py as any).mountNodeFS("/site", "/site");

      const runnerNs = py.toPy({});
      py.runPython(PY_BOOTSTRAP, { globals: runnerNs, filename: "<runner>" });
      const viewFn = runnerNs.get("_runner_view");
      const maxInput = Number(req.max_input_bytes ?? 20 * 1024 * 1024);
      const maxOutput = Number(req.max_output_bytes ?? 4 * 1024 * 1024);
      const maxSide = Number(req.max_side ?? 1568);

      const resTuple = viewFn(checked.guestPath, maxInput, maxOutput, maxSide);
      payload = String(resTuple.get(0));
      const imgPy = resTuple.get(1);
      if (imgPy !== null && imgPy !== undefined) {
        const imgBytes: Uint8Array = imgPy.toJs();
        writeFileSync(`${runDir}/image`, imgBytes);
      }
    } else if (req.op === "run") {
      const py = await loadPyodide({
        lockFileContents: EMPTY_LOCK,
        packageBaseUrl: "/site/",
      } as any);
      (py as any).setStdout({
        write(buf: Uint8Array) {
          writeAll(stdoutWriteSync, buf);
          return buf.length;
        },
      });
      (py as any).setStderr({
        write(buf: Uint8Array) {
          writeAll(stderrWriteSync, buf);
          return buf.length;
        },
      });

      const FS = (py as any).FS;
      FS.mkdirTree("/work");
      (py as any).mountNodeFS("/work", workDir);
      FS.mkdirTree("/site");
      (py as any).mountNodeFS("/site", "/site");

      const runnerNs = py.toPy({});
      py.runPython(PY_BOOTSTRAP, { globals: runnerNs, filename: "<runner>" });
      const execFn = runnerNs.get("_runner_exec");
      payload = String(await execFn(String(req.code ?? "")));
    } else {
      payload = errorPayload("ValueError", `Unknown op: ${req.op}`);
    }
  } catch (e: any) {
    const type = String(e?.type ?? e?.name ?? "Error");
    const msg = String(e?.message ?? e);
    payload = errorPayload(type, msg);
  }

  writeResult(resultPath, payload);
  denoExit(0);
}

main().catch((e) => {
  try {
    writeAll(stderrWriteSync, enc.encode(`runner.ts fatal: ${e}\n`));
  } catch {
    // Ignore.
  }
  denoExit(1);
});
