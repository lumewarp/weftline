import { loadPyodide } from "npm:pyodide@314.0.8";
const want = (await Deno.readTextFile("packages.txt")).split("\n").map(s => s.trim()).filter(s => s && !s.startsWith("#"));
const py = await loadPyodide();
await py.loadPackage("micropip");
py.globals.set("want", py.toPy(want));
const lock = JSON.parse(await py.runPythonAsync("import micropip\nawait micropip.install(want)\nmicropip.freeze()"));
const base = `https://cdn.jsdelivr.net/pyodide/v${py.version}/full/`;
const loaded = new Set(Object.keys(py.loadedPackages).map(n => n.toLowerCase().replace(/[-_.]+/g, "-")));
await Deno.mkdir("/packages", { recursive: true });
const norm = (s: string) => s.toLowerCase().replace(/[-_.]+/g, "-");
const tops: Record<string, string[]> = JSON.parse(await py.runPythonAsync(`
import json, importlib.metadata as m, re
out = {}
for mod, dists in m.packages_distributions().items():
    for d in dists: out.setdefault(re.sub(r"[-_.]+", "-", d).lower(), []).append(mod)
json.dumps(out)`));
const keep: Record<string, any> = {};
for (const [k, p] of Object.entries<any>(lock.packages)) {
  if (!loaded.has(k.toLowerCase().replace(/[-_.]+/g, "-"))) continue;
  const src: string = p.file_name;
  let bytes: Uint8Array;
  if (src.startsWith("/")) bytes = await Deno.readFile(src);
  else {
    const res = await fetch(/^https?:/.test(src) ? src : base + src);
    if (!res.ok) throw new Error(`${k}: HTTP ${res.status}`);
    bytes = new Uint8Array(await res.arrayBuffer());
  }
  const hash = [...new Uint8Array(await crypto.subtle.digest("SHA-256", bytes))].map(b => b.toString(16).padStart(2, "0")).join("");
  if (p.sha256 && p.sha256 !== hash) throw new Error("hash mismatch: " + k);
  p.file_name = decodeURIComponent(src.split("/").pop()!);
  if (!p.imports?.length) p.imports = tops[norm(k)] ?? [];
  await Deno.writeFile("/packages/" + p.file_name, bytes);
  keep[k] = p;
}
lock.packages = keep;
await Deno.writeTextFile("/packages/pyodide-lock.json", JSON.stringify(lock));
console.log(Object.values<any>(keep).map(p => `${p.name}==${p.version}`).join(" "));
