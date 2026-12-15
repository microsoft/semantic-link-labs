"""Chart series for the DAX load tester."""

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


def _round(values) -> list:
    return [None if v is None or math.isnan(v) else round(float(v), 2) for v in values]


def run_series(
    csv_path: Union[str, Path], trace_csv_path: Optional[Union[str, Path]] = None
) -> dict:
    """
    Buckets a load test's executions (and, with a trace, engine CPU) into the
    series the widget charts: client duration (mean and min–max), queries per
    second (success and error), active users and engine CPU-seconds per second.

    Buckets are aligned to the test start and sized to about 20 per run.
    """
    import pandas as pd

    df = pd.read_csv(csv_path)
    if df.empty:
        raise RuntimeError(f"The executions CSV is empty: {csv_path}")
    duration_s = max(float(df["StartTimeMs"].max()) / 1000, 1.0)
    bucket_s = _bucket_size(duration_s)
    count = max(1, int(math.ceil(duration_s / bucket_s)))
    df["bucket"] = (
        (df["StartTimeMs"] // (bucket_s * 1000)).clip(upper=count - 1).astype(int)
    )
    buckets = pd.RangeIndex(count)
    ok = df[df["Outcome"] == "Success"].groupby("bucket")["DurationMs"]
    errors = (
        df[df["Outcome"] == "Error"]
        .groupby("bucket")
        .size()
        .reindex(buckets, fill_value=0)
    )
    successes = ok.size().reindex(buckets, fill_value=0)
    # The last bucket may be partial, so rates use the time it covers.
    widths = [min(bucket_s, max(duration_s - b * bucket_s, 1e-3)) for b in buckets]
    users = df.groupby("bucket")["ActiveUsersAtStart"].max().reindex(buckets)

    series = {
        "bucketSeconds": bucket_s,
        "time": [b * bucket_s for b in buckets],
        "meanMs": _round(ok.mean().reindex(buckets)),
        "minMs": _round(ok.min().reindex(buckets)),
        "maxMs": _round(ok.max().reindex(buckets)),
        "successQps": _round(s / w for s, w in zip(successes, widths)),
        "errorQps": _round(e / w for e, w in zip(errors, widths)),
        "activeUsers": _round(users),
        "cpu": None,
    }
    centers, cpu, throttle, cpu_bucket = _cpu_per_second(trace_csv_path, df, duration_s)
    if centers:
        series["cpu"] = {
            "bucketSeconds": cpu_bucket,
            "time": [c - cpu_bucket / 2 for c in centers],
            "cpuPerSecond": _round(cpu),
            "throttlePerSecond": _round(throttle) if throttle else None,
            "peak": round(max(cpu), 2),
            "average": round(sum(cpu) * cpu_bucket / duration_s, 2),
        }
    return series
