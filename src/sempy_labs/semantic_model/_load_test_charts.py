"""Run charts for the DAX load tester."""

import json
import math
import os
from pathlib import Path
from typing import Optional, Union

_NICE_BUCKETS_S = (1, 2, 5, 10, 15, 30, 60, 120, 300, 600)


def _bucket_size(duration_s: float, target_buckets: int = 20) -> float:
    """Snaps to the smallest 'nice' bucket size giving at most ~20 buckets."""
    raw = max(1.0, duration_s / max(1, target_buckets))
    return float(next((n for n in _NICE_BUCKETS_S if n >= raw), _NICE_BUCKETS_S[-1]))


def _parse_metrics(text):
    try:
        payload = json.loads(text)
        cpu, duration = payload.get("totalCpuTimeMs"), payload.get("durationMs")
        if cpu is None or duration is None:
            return None, None, None
        return (
            float(cpu),
            float(duration),
            float(payload.get("capacityThrottlingMs") or 0),
        )
    except (ValueError, TypeError, AttributeError):
        return None, None, None


def _cpu_per_second(trace_csv_path, df, duration_s):
    """
    Spreads ExecutionMetrics CPU (and capacity throttling) over each query's
    wall-clock interval and returns ``(centers, cpu_s_per_s, throttle_s_per_s,
    bucket_s)``, or four ``None`` values when the trace has no CPU data.
    """
    import pandas as pd

    empty = (None, None, None, None)
    if not trace_csv_path or not os.path.exists(trace_csv_path):
        return empty
    try:
        trace = pd.read_csv(trace_csv_path)
    except pd.errors.EmptyDataError:
        return empty
    if trace.empty or "EventClass" not in trace or "TextData" not in trace:
        return empty
    trace = trace[
        (trace["EventClass"] == "ExecutionMetrics") & trace["TextData"].notna()
    ].copy()
    if trace.empty:
        return empty
    parsed = trace["TextData"].map(_parse_metrics)
    trace["CpuMs"] = parsed.map(lambda p: p[0])
    trace["DurationMs"] = parsed.map(lambda p: p[1])
    trace["ThrottleMs"] = parsed.map(lambda p: p[2])
    trace = trace[(trace["CpuMs"] > 0) & (trace["DurationMs"] > 0)]
    if trace.empty or df.empty:
        return empty

    # Test start (UTC) = StartUtc - StartTimeMs for any execution.
    starts = pd.to_datetime(df["StartUtc"], utc=True, format="ISO8601")
    first = df["StartTimeMs"].idxmin()
    t0 = starts.loc[first] - pd.to_timedelta(df["StartTimeMs"].loc[first], unit="ms")
    ends = pd.to_datetime(trace["UtcTimestamp"], utc=True, format="ISO8601")
    trace["end_s"] = (ends - t0).dt.total_seconds()
    trace["start_s"] = trace["end_s"] - trace["DurationMs"] / 1000.0

    bucket_s = _bucket_size(duration_s)
    n_buckets = max(1, int(math.ceil(duration_s / bucket_s)))
    cpu_ms = [0.0] * n_buckets
    throttle_ms = [0.0] * n_buckets

    def spread(start, end, total_ms, sink):
        if end <= 0 or start >= duration_s or end <= start:
            return
        start, end = max(start, 0.0), min(end, duration_s)
        if end <= start:
            return
        per_s = total_ms / (end - start)
        for b in range(
            int(start // bucket_s), int(min(n_buckets - 1, end // bucket_s)) + 1
        ):
            low = b * bucket_s
            sink[b] += per_s * max(0.0, min(end, low + bucket_s) - max(start, low))

    throttled = False
    for start, end, cpu, throttle in trace[
        ["start_s", "end_s", "CpuMs", "ThrottleMs"]
    ].itertuples(index=False):
        spread(float(start), float(end), float(cpu), cpu_ms)
        # Throttling delays the start of engine work.
        if throttle:
            throttled = True
            spread(
                float(start) - throttle / 1000.0,
                float(start),
                float(throttle),
                throttle_ms,
            )

    centers = [(b + 0.5) * bucket_s for b in range(n_buckets)]
    cpu = [(ms / 1000.0) / bucket_s for ms in cpu_ms]
    throttle = [(ms / 1000.0) / bucket_s for ms in throttle_ms] if throttled else None
    return centers, cpu, throttle, bucket_s


def plot_run(
    csv_path: Union[str, Path],
    *,
    title: Optional[str] = None,
    trace_csv_path: Optional[Union[str, Path]] = None,
):
    """
    Plots query duration, throughput, active users and (with a trace) engine
    CPU-seconds per second from a load test's executions CSV.

    Returns the matplotlib figure without displaying it.
    """
    import pandas as pd
    import matplotlib.pyplot as plt

    df = pd.read_csv(csv_path)
    if df.empty:
        raise RuntimeError(f"The executions CSV is empty: {csv_path}")

    t_min, t_max = df["StartTimeMs"].min(), df["StartTimeMs"].max()
    duration_s = max((t_max - t_min) / 1000, 1)
    n_buckets = min(
        max(1, int(math.ceil(duration_s / _bucket_size(duration_s)))), max(1, len(df))
    )
    df["bucket"] = pd.cut(df["StartTimeMs"], bins=n_buckets, labels=False)
    ok = df[df["Outcome"] == "Success"]
    agg = (
        ok.groupby("bucket")
        .agg(
            count=("DurationMs", "count"),
            mean_ms=("DurationMs", "mean"),
            min_ms=("DurationMs", "min"),
            max_ms=("DurationMs", "max"),
            t=("StartTimeMs", "mean"),
        )
        .reset_index()
        .merge(
            df[df["Outcome"] == "Error"]
            .groupby("bucket")
            .agg(err_count=("DurationMs", "count"))
            .reset_index(),
            on="bucket",
            how="left",
        )
        .merge(
            df.groupby("bucket")
            .agg(active_users=("ActiveUsersAtStart", "max"))
            .reset_index(),
            on="bucket",
            how="left",
        )
        .fillna(0)
    )
    agg["time_s"] = (agg["t"] - t_min) / 1000

    cpu_x, cpu_y, throttle_y, cpu_bw = _cpu_per_second(trace_csv_path, df, duration_s)
    have_cpu = bool(cpu_x)
    fig, axes = plt.subplots(
        4 if have_cpu else 3,
        1,
        figsize=(14, 13 if have_cpu else 10),
        sharex=True,
        gridspec_kw={"height_ratios": [3, 1, 1, 2] if have_cpu else [3, 1, 1]},
    )
    ax1, ax2, ax3 = axes[0], axes[1], axes[2]
    ax1.fill_between(
        agg["time_s"],
        agg["min_ms"],
        agg["max_ms"],
        alpha=0.15,
        color="steelblue",
        label="min–max",
    )
    ax1.plot(
        agg["time_s"], agg["mean_ms"], color="steelblue", linewidth=1.5, label="mean"
    )
    ax1.plot(
        agg["time_s"],
        agg["max_ms"],
        color="coral",
        linewidth=0.8,
        alpha=0.7,
        label="max",
    )
    ax1.set_ylabel("Duration (ms)")
    if title:
        ax1.set_title(title)

    width = duration_s / n_buckets
    ax2.bar(
        agg["time_s"],
        agg["count"] / width,
        width=width * 0.9,
        color="steelblue",
        alpha=0.6,
        label="QPS (success)",
    )
    if agg["err_count"].sum() > 0:
        ax2.bar(
            agg["time_s"],
            agg["err_count"] / width,
            width=width * 0.9,
            bottom=agg["count"] / width,
            color="red",
            alpha=0.6,
            label="QPS (error)",
        )
    ax2.set_ylabel("Queries/sec")

    ax3.plot(
        agg["time_s"],
        agg["active_users"],
        color="green",
        linewidth=1.5,
        label="Active users",
    )
    ax3.fill_between(agg["time_s"], 0, agg["active_users"], alpha=0.1, color="green")
    ax3.set_ylabel("Users")
    ax3.set_ylim(bottom=0)
    for axis in (ax1, ax2, ax3):
        axis.legend(loc="upper left")
        axis.grid(True, alpha=0.3)

    if have_cpu:
        ax4 = axes[3]
        ax4.bar(
            cpu_x,
            cpu_y,
            width=cpu_bw * 0.9,
            color="purple",
            alpha=0.65,
            label="Engine CPU (CPU-seconds / second)",
        )
        ax4.set_ylabel("CPU s/s")
        ax4.grid(True, alpha=0.3)
        ax4.set_ylim(bottom=0)
        legend = (
            f"peak={max(cpu_y):.1f}  avg={sum(cpu_y) * cpu_bw / duration_s:.1f}  "
            f"bucket={cpu_bw:g}s"
        )
        handles, labels = ax4.get_legend_handles_labels()
        if throttle_y and any(v > 0 for v in throttle_y):
            # Throttling is queued time, not CPU, so it gets its own axis.
            right = ax4.twinx()
            right.plot(
                cpu_x,
                throttle_y,
                color="darkorange",
                linewidth=3.0,
                marker="o",
                markersize=4,
                label="Throttle (s / s, queued)",
            )
            right.set_ylabel("Throttle s/s", color="darkorange")
            right.tick_params(axis="y", labelcolor="darkorange")
            right.set_ylim(bottom=0)
            legend += (
                f"\nthrottle peak={max(throttle_y):.1f}  "
                f"total={sum(throttle_y) * cpu_bw:.0f}s"
            )
            extra_handles, extra_labels = right.get_legend_handles_labels()
            handles, labels = handles + extra_handles, labels + extra_labels
        ax4.legend(handles, labels, loc="upper left", title=legend)
    axes[-1].set_xlabel("Time (seconds)")
    fig.tight_layout()
    # Detach from pyplot so the inline backend doesn't display it too.
    plt.close(fig)
    return fig
