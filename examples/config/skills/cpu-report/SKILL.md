---
name: cpu-report
description: Turn a CPU utilization CSV file into a time-series chart (PNG) and a short summary using the run and file tools of your workspace.
---

# CPU Report

Use this workflow when the user provides a CPU CSV file and wants a chart and summary.
It works with either workspace: `assistant` has a Linux VM with a shell, and
`assistant-slim` has a Python-only Pyodide sandbox.

## Steps

1. **Import the attached CSV** (if the user attached a file like `Attached file: file_...`):
   Call the `import` tool of your workspace (`workspace__import` or
   `workspace-slim__import`) to copy it into `/work` (for example `path="cpu.csv"`).

2. **Inspect the columns first**:
   Use the `run` tool of your workspace (`workspace__run` or `workspace-slim__run`).
   In the VM, a shell command works:
   ```bash
   head -n 5 /work/cpu.csv && wc -l /work/cpu.csv
   ```
   In workspace-slim, use Python:
   ```python
   import pandas as pd
   df = pd.read_csv("/work/cpu.csv")
   print(df.head())
   print(df.columns.tolist())
   ```
   Note the timestamp column, CPU metric column(s), units (`0-100` percent vs `0-1` fraction), and any host/core column.

3. **Write and run the plotting script**:
   Read `scripts/plot_cpu.py` from this skill with `skills__view(name="cpu-report", path="scripts/plot_cpu.py")`, write it to `/work/plot_cpu.py` with the `run` tool, and start it.
   In the VM:
   ```bash
   python3 /work/plot_cpu.py /work/cpu.csv /work/cpu_report.png
   ```
   In workspace-slim, set `sys.argv` and use `runpy`; assign the result to `_` so the tool does not return the whole module dictionary:
   ```python
   import runpy, sys
   sys.argv = ["/work/plot_cpu.py", "/work/cpu.csv", "/work/cpu_report.png"]
   _ = runpy.run_path("/work/plot_cpu.py", run_name="__main__")
   ```
   It finds the time column, draws one line for each host and core, and reads percent
   strings and epoch times. Change the script when the columns have other names, when
   it notes that times repeat (rows of several sources in one line), or when there are
   more than about ten lines.
   It writes the PNG chart and prints summary statistics (mean, median, p95, min, max, and peak time) to stdout.

4. **Check the picture**:
   If you can see images, call the `view` tool of your workspace
   (`workspace__view` or `workspace-slim__view`) with `path="cpu_report.png"` to verify that axes, labels, legend, and peaks are legible. Fix and re-run if anything is clipped or unreadable.

5. **Deliver the chart and summary**:
   Call the `export` tool of your workspace (`workspace__export` or
   `workspace-slim__export`) with `path="cpu_report.png"` so the user can download the image. Then write a short summary covering the time range, average and p95 utilization, peak value and when it occurred, and any notable spikes or trends.
