"""Plot CPU utilization from a CSV file and print summary statistics.

Usage:
    python3 plot_cpu.py <input.csv> <output.png>
"""

import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

TIME_NAMES = {"timestamp", "time", "datetime", "date", "ts"}
HOST_NAMES = {"host", "hostname", "instance", "node", "server", "pod"}
ID_NAMES = {"cpu_core", "core", "cpu_id", "core_id"}
CPU_HINTS = ("cpu", "util", "usage", "load")


def find(df, names):
    return next((c for c in df.columns if c.strip().lower() in names), None)


def to_number(column):
    """Numbers, also from text such as "45%"."""
    if column.dtype.kind in "if":
        return column
    return pd.to_numeric(
        column.astype(str).str.strip().str.rstrip("%"), errors="coerce"
    )


def to_time(column):
    """Dates, or seconds / milli / micro / nanoseconds since 1970."""
    number = to_number(column)
    if number.notna().all() and number.abs().max() > 1e8:
        size = number.abs().max()
        unit = (
            "s"
            if size < 1e11
            else "ms"
            if size < 1e14
            else "us"
            if size < 1e17
            else "ns"
        )
        return pd.to_datetime(number, unit=unit)
    return pd.to_datetime(column, errors="coerce")


def main(source, target):
    df = pd.read_csv(source)
    time_col, host_col, id_col = (
        find(df, TIME_NAMES),
        find(df, HOST_NAMES),
        find(df, ID_NAMES),
    )

    df["_x"] = range(len(df))
    is_time = False
    if time_col:
        times = to_time(df[time_col])
        if times.notna().any():
            df["_x"], is_time = times, True
            df = df.dropna(subset=["_x"]).sort_values("_x")

    skip = {time_col, host_col, id_col, "_x"}
    values = {c: to_number(df[c]) for c in df.columns if c not in skip}
    values = {c: v for c, v in values.items() if v.notna().any()}
    values = {
        c: v for c, v in values.items() if any(h in c.lower() for h in CPU_HINTS)
    } or values
    if not values:
        sys.exit("No column with numbers found.")

    # One line for each value column and, when there are such columns, host and core.
    groups = [c for c in (host_col, id_col) if c]
    parts = df.groupby(groups, sort=True) if groups else [((), df)]
    lines = []
    for key, rows in parts:
        for column, series in values.items():
            series = series.loc[rows.index].dropna()
            if series.empty:
                continue
            label = " ".join(
                [*map(str, key if isinstance(key, tuple) else (key,)), column]
            )
            lines.append((label, rows.loc[series.index, "_x"], series))

    fig, ax = plt.subplots(figsize=(10, 4.5), dpi=150)
    for label, x, series in lines:
        ax.plot(
            x, series, linewidth=1.6, label=label, marker="." if len(series) < 3 else ""
        )
        peak = series.idxmax()
        print(
            f"{label}: rows={len(series)} mean={series.mean():.2f} "
            f"median={series.median():.2f} p95={series.quantile(0.95):.2f} "
            f"min={series.min():.2f} max={series.max():.2f} peak_at={x.loc[peak]}"
        )
        if not is_time or x.duplicated().any():
            print(f"{label}: note: no time column, or times that repeat")
        if len(lines) == 1:
            ax.scatter([x.loc[peak]], [series.loc[peak]], color="crimson", zorder=5)
            ax.annotate(
                f"Peak: {series.loc[peak]:.1f}",
                xy=(x.loc[peak], series.loc[peak]),
                xytext=(8, 4),
                textcoords="offset points",
                fontsize=9,
                color="crimson",
            )
    if len(lines) > 1:
        ax.legend(loc="best", fontsize=8)

    ax.margins(y=0.12)
    ax.set_title("CPU Utilization")
    ax.set_xlabel(time_col if is_time else "Row")
    highest = max(series.max() for _, _, series in lines)
    ax.set_ylabel("CPU (fraction)" if highest <= 1 else "CPU (%)")
    ax.grid(True, linestyle="--", alpha=0.4)
    if is_time:
        fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(target)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2])
