import { loadPyodide } from "npm:pyodide@314.0.8";
const t0 = performance.now();
const py = await loadPyodide({ lockFileContents: await Deno.readTextFile("/packages/pyodide-lock.json"), packageBaseUrl: "/packages/" } as any);
const code = Deno.args[0];
await py.loadPackagesFromImports(code, { messageCallback: () => {} });
const t1 = performance.now();
console.log(await py.runPythonAsync(code));
console.log(`load ${(t1 - t0) | 0}ms run ${(performance.now() - t1) | 0}ms`);
