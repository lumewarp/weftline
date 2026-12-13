import { loadPyodide } from "npm:pyodide@314.0.8";

const norm = (s: string) => s.toLowerCase().replace(/[-_.]+/g, "-");

// Parse exact name==version pins from packages.txt.
const rawLines = (await Deno.readTextFile("/app/packages.txt"))
  .split("\n")
  .map((s) => s.trim())
  .filter((s) => s && !s.startsWith("#"));

const pinned = new Map<string, string>();
for (const line of rawLines) {
  const m = line.match(/^([A-Za-z0-9._-]+)==([A-Za-z0-9._+-]+)$/);
  if (!m) {
    throw new Error(`packages.txt line must be pinned as name==version: ${line}`);
  }
  pinned.set(norm(m[1]), m[2]);
}

const py = await loadPyodide();
await py.loadPackage("micropip");

const toInstall = [...pinned.entries()].map(([name, ver]) => `${name}==${ver}`);

py.globals.set("want", py.toPy(toInstall));
const freezeRaw: string = await py.runPythonAsync(`
import micropip
await micropip.install(want)
micropip.freeze()
`);
const lock = JSON.parse(freezeRaw);

// Build map of actually loaded packages -> version (excluding build-only micropip).
const resolved = new Map<string, string>();
for (const rawName of Object.keys(py.loadedPackages)) {
  const key = norm(rawName);
  if (key === "micropip") continue;
  const entry =
    lock.packages[rawName] ??
    Object.values<any>(lock.packages).find((p) => norm(p.name) === key);
  if (!entry) {
    throw new Error(`Loaded package missing from micropip.freeze(): ${rawName}`);
  }
  resolved.set(key, String(entry.version));
}

// Verify exact 1-to-1 match between resolved packages and packages.txt.
const diffs: string[] = [];
for (const [name, ver] of [...resolved.entries()].sort()) {
  const wantVer = pinned.get(name);
  if (wantVer === undefined) {
    diffs.push(`+ unpinned dependency: ${name}==${ver}`);
  } else if (wantVer !== ver) {
    diffs.push(`~ version mismatch: ${name} want ${wantVer}, got ${ver}`);
  }
}
for (const [name, ver] of [...pinned.entries()].sort()) {
  if (!resolved.has(name)) {
    diffs.push(`- unused pin: ${name}==${ver}`);
  }
}
if (diffs.length > 0) {
  console.error("Package pin check failed:\n" + diffs.join("\n"));
  Deno.exit(1);
}

console.log(
  `Verified ${resolved.size} pinned packages: ` +
    [...resolved.entries()]
      .sort()
      .map(([k, v]) => `${k}==${v}`)
      .join(" "),
);

// Unpack site-packages + sqlite3 into /site, prune test directories, precompile .pyc.
Deno.mkdirSync("/site", { recursive: true });
(py as any).FS.mkdirTree("/out");
(py as any).mountNodeFS("/out", "/site");

const stats = await py.runPythonAsync(`
import compileall
import glob
import json
import os
import py_compile
import shutil
import site
import sys

sp = site.getsitepackages()[0]

def ignore_build_only(directory, names):
    ignored = set()
    if directory == sp:
        for n in names:
            if n == "micropip" or n.startswith("micropip-"):
                ignored.add(n)
    return ignored

shutil.copytree(
    sp,
    "/out",
    dirs_exist_ok=True,
    copy_function=shutil.copyfile,
    ignore=ignore_build_only,
)

# Copy unvendored stdlib sqlite3 package and its C extension if present in stdlib.
stdlib = os.path.dirname(os.__file__)
sqlite_pkg = os.path.join(stdlib, "sqlite3")
if os.path.isdir(sqlite_pkg):
    shutil.copytree(
        sqlite_pkg,
        "/out/sqlite3",
        dirs_exist_ok=True,
        copy_function=shutil.copyfile,
    )
for ext in glob.glob(os.path.join(stdlib, "lib-dynload", "_sqlite3*.so")) + glob.glob(
    os.path.join(stdlib, "_sqlite3*.so")
):
    shutil.copyfile(ext, os.path.join("/out", os.path.basename(ext)))

# Remove package test directories (keep 'testing' modules that libraries import).
removed_dirs = 0
for root, dirs, _files in os.walk("/out", topdown=True):
    for d in list(dirs):
        if d == "tests":
            shutil.rmtree(os.path.join(root, d))
            dirs.remove(d)
            removed_dirs += 1
sample_data = "/out/matplotlib/mpl-data/sample_data"
if os.path.isdir(sample_data):
    shutil.rmtree(sample_data)
    removed_dirs += 1

compileall.compile_dir(
    "/out",
    quiet=2,
    ddir="/site",
    invalidation_mode=py_compile.PycInvalidationMode.UNCHECKED_HASH,
    optimize=0,
)

json.dumps({"entries": len(os.listdir("/out")), "removed_test_dirs": removed_dirs})
`);
console.log("Unpacked /site:", stats);

// Second pass: load a clean Pyodide with only /site mounted to build the
// matplotlib font cache with /site paths and verify all key imports.
const EMPTY_LOCK =
  '{"info":{"abi_version":"2026_0","arch":"wasm32","platform":"emscripten_5_0_3","version":"314.0.8","python":"3.14.2"},"packages":{}}';
const py2 = await loadPyodide({
  lockFileContents: EMPTY_LOCK,
  packageBaseUrl: "/site/",
} as any);
(py2 as any).FS.mkdirTree("/site");
(py2 as any).mountNodeFS("/site", "/site");

const verifyOut = await py2.runPythonAsync(`
import os, sys
sys.path.append("/site")
sys.dont_write_bytecode = True
os.makedirs("/site/.mplconfig", exist_ok=True)
os.environ["MPLBACKEND"] = "Agg"
os.environ["MPLCONFIGDIR"] = "/site/.mplconfig"

import sqlite3
import numpy as np
import pandas as pd
import scipy.stats
import matplotlib
import matplotlib.pyplot as plt
import tabulate
from PIL import Image

fig, ax = plt.subplots()
ax.plot([1, 2, 3], [1, 4, 9])
plt.close(fig)

cache_files = os.listdir("/site/.mplconfig")
f"ok cache={cache_files} pandas={pd.__version__} scipy={scipy.__version__} mpl={matplotlib.__version__}"
`);
console.log("Verified /site standalone:", verifyOut);
Deno.exit(0);
