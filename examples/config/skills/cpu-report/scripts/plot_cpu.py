"""Plot CPU utilization from a CSV file and print summary statistics.

Usage:
    python3 plot_cpu.py <input.csv> <output.png>
"""

from __future__ import annotations

import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import pandas as pd

TIME_NAMES = {"timestamp", "time", "datetime", "date", "ts"}
CPU_HINTS = ("cpu", "util", "usage", "load")


def pick_time_column(df: pd.DataFrame) -> str | None:
    for col in df.columns:
        if col.strip().lower() in TIME_NAMES:
            return col
    return None


def pick_cpu_columns(df: pd.DataFrame, time_col: str | None) -> list[str]:
    numeric = [
        c for c in df.columns if c != time_col and pd.api.types.is_numeric_dtype(df[c])
    ]
    preferred = [c for c in numeric if any(h in c.lower() for h in CPU_HINTS)]
    return preferred or numeric


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(f"Usage: {argv[0]} <input.csv> <output.png>", file=sys.stderr)
        return 1

    input_path = Path(argv[1])
    output_path = Path(argv[2])
    df = pd.read_csv(input_path)
    if df.empty:
        print("CSV file has no rows.", file=sys.stderr)
        return 1

    time_col = pick_time_column(df)
    if time_col is not None:
        parsed = pd.to_datetime(df[time_col], errors="coerce")
        if parsed.notna().any():
            df = df.assign(_time=parsed).dropna(subset=["_time"]).sort_values("_time")
            x = df["_time"]
            is_time = True
        else:
            x = df.index
            is_time = False
    else:
        x = df.index
        is_time = False

    cpu_cols = pick_cpu_columns(df, time_col)
    if not cpu_cols:
        print("No numeric CPU columns found.", file=sys.stderr)
        return 1

    fig, ax = plt.subplots(figsize=(10, 4.5), dpi=150)
    for col in cpu_cols:
        series = df[col].dropna()
        ax.plot(x.loc[series.index], series, linewidth=1.6, label=col)
        peak_idx = series.idxmax()
        peak_val = series.loc[peak_idx]
        peak_x = x.loc[peak_idx]
        print(
            f"{col}: rows={len(series)} mean={series.mean():.2f} "
            f"median={series.median():.2f} p95={series.quantile(0.95):.2f} "
            f"min={series.min():.2f} max={peak_val:.2f} peak_at={peak_x}"
        )

    if len(cpu_cols) == 1:
        col = cpu_cols[0]
        series = df[col].dropna()
        peak_idx = series.idxmax()
        ax.scatter([x.loc[peak_idx]], [series.loc[peak_idx]], color="crimson", zorder=5)
        ax.annotate(
            f"Peak: {series.loc[peak_idx]:.1f}",
            xy=(x.loc[peak_idx], series.loc[peak_idx]),
            xytext=(8, 4),
            textcoords="offset points",
            fontsize=9,
            color="crimson",
        )
        ax.margins(y=0.12)
    else:
        ax.legend(loc="best", frameon=True)

    ax.set_title("CPU Utilization")
    ax.set_xlabel(time_col or "Sample")
    ax.set_ylabel("CPU (%)")
    ax.grid(True, linestyle="--", alpha=0.4)
    if is_time:
        ax.xaxis.set_major_formatter(
            mdates.AutoDateFormatter(ax.xaxis.get_major_locator())
        )
        fig.autofmt_xdate()

    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(output_path)
    plt.close(fig)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
