"""Per-phase timings of one widget action (support diagnostics).

A recording is started for each action the widget handles. Code marks phases with
:func:`phase` (or :func:`timed`); each phase records its *exclusive* time (its nested
phases are counted under their own names), so the phases and ``other`` add up to the
action's total. The breakdown is logged at DEBUG, published on the widget's
``timings`` trait and kept for :func:`report`, so a tester can send it from Fabric::

    from sempy_labs.migration._purview_to_fabric import _timings
    _timings.report()

Outside a recording, phases cost one attribute read.
"""

import collections
import contextlib
import functools
import gc
import logging
import threading
import time
from typing import Any, Callable, Dict, Iterator, List, Optional

logger = logging.getLogger("sempy_labs.migration.purview_to_fabric.timings")

_local = threading.local()
# The latest actions' breakdowns (newest last), for report().
_RECENT: "collections.deque[Dict[str, Any]]" = collections.deque(maxlen=50)


class Recording:
    """The phases of one action, in seconds of exclusive time."""

    def __init__(self, action: str) -> None:
        self.action = action
        self.started = time.perf_counter()
        self.phases: Dict[str, float] = {}
        self.calls: Dict[str, int] = {}
        self._stack: List[List[Any]] = []
        self.total: Optional[float] = None
        # Work of other threads (parallel reads): reported, not part of the total.
        self.details: Dict[str, List[float]] = {}
        self.messages: List[str] = []
        self._lock = threading.Lock()

    def detail(self, name: str, seconds: float = 0.0) -> None:
        """Record work done in another thread (or an event, with 0 seconds)."""

        with self._lock:
            found = self.details.setdefault(name, [0.0, 0])
            found[0] += seconds
            found[1] += 1

    def enter(self, name: str) -> None:
        self._stack.append([name, time.perf_counter(), 0.0])

    def leave(self) -> None:
        name, started, nested = self._stack.pop()
        spent = time.perf_counter() - started
        self.phases[name] = self.phases.get(name, 0.0) + max(0.0, spent - nested)
        self.calls[name] = self.calls.get(name, 0) + 1
        if self._stack:
            self._stack[-1][2] += spent

    def finish(self) -> Dict[str, Any]:
        self.total = time.perf_counter() - self.started
        spent = sum(self.phases.values())
        phases = sorted(self.phases.items(), key=lambda kv: -kv[1])
        return {
            "action": self.action,
            "seconds": round(self.total, 3),
            "messages": list(self.messages[:40]),
            "phases": [
                {"phase": k, "seconds": round(v, 3), "calls": self.calls[k]}
                for k, v in phases
            ]
            + [{"phase": "other", "seconds": round(max(0.0, self.total - spent), 3)}]
            + [
                {
                    "phase": k,
                    "seconds": round(v[0], 3),
                    "calls": v[1],
                    "parallel": True,
                }
                for k, v in sorted(self.details.items(), key=lambda kv: -kv[1][0])
            ],
        }


def current() -> Optional[Recording]:
    return getattr(_local, "recording", None)


@contextlib.contextmanager
def recording(action: str) -> Iterator[Recording]:
    """Record the phases of one action on this thread."""

    previous = current()
    rec = Recording(action)
    _local.recording = rec
    try:
        yield rec
    finally:
        _local.recording = previous


@contextlib.contextmanager
def phase(name: str) -> Iterator[None]:
    rec = current()
    if rec is None:
        yield
        return
    rec.enter(name)
    try:
        yield
    finally:
        rec.leave()


def note(name: str) -> None:
    """Record that something happened (a zero-time phase, counted), for example why
    a saved plan was not used: ``plan.saved_rejected:<reason>``."""

    rec = current()
    if rec is not None:
        rec.phases[name] = rec.phases.get(name, 0.0)
        rec.calls[name] = rec.calls.get(name, 0) + 1


def message(text: str) -> None:
    """A diagnostic line kept with the action's timings and logged at DEBUG."""

    logger.debug("Purview to Fabric: %s", text)
    rec = current()
    if rec is not None:
        rec.messages.append(text)


def timed(name: str) -> Callable[[Callable], Callable]:
    """Decorate a function so its calls are counted under ``name``."""

    def decorate(fn: Callable) -> Callable:
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            if current() is None:
                return fn(*args, **kwargs)
            with phase(name):
                return fn(*args, **kwargs)

        return wrapper

    return decorate


def text(result: Dict[str, Any], limit: int = 12) -> str:
    """One line: ``adopt 4.2 s: policy.eval 1.3 s, publish.rows 0.8 s, ...``."""

    parts = [
        f"{p['phase']} {p['seconds']:.2f} s"
        + (" (parallel)" if p.get("parallel") else "")
        for p in result["phases"][:limit]
        if p["seconds"] >= 0.01 or ":" in p["phase"]
    ]
    parts += [
        f"{p['phase']} {p['seconds']:.2f} s (parallel)"
        for p in result["phases"][limit:]
        if p.get("parallel") and (p["seconds"] >= 0.01 or ":" in p["phase"])
    ]
    return f"{result['action']} {result['seconds']:.1f} s: " + ", ".join(parts)


def log(result: Dict[str, Any]) -> None:
    _RECENT.append(result)
    logger.debug("Purview to Fabric timings: %s", text(result))


def recent() -> List[Dict[str, Any]]:
    """The latest actions' per-phase timings, newest first."""

    return list(reversed(_RECENT))


def report(count: int = 10) -> str:
    """Print (and return) the latest actions' per-phase timings, newest first."""

    lines = []
    for result in recent()[:count]:
        lines.append(f"{result['action']}: {result['seconds']:.2f} s")
        lines.extend(f"    ! {m}" for m in result.get("messages") or [])
        lines.extend(
            f"    {p['phase']:<32} {p['seconds']:8.3f} s  x{p.get('calls', '')}"
            + ("  (parallel)" if p.get("parallel") else "")
            for p in result["phases"]
            if p["seconds"] >= 0.005 or ":" in p["phase"]
        )
    found = "\n".join(lines) or "No action was timed yet."
    print(found)
    return found


_gc_lock = threading.Lock()
_gc_pauses = 0
_local_state: Dict[str, Any] = {}


@contextlib.contextmanager
def paused_gc() -> Iterator[None]:
    """Pause Python's cyclic garbage collector while an action runs.

    A loaded migration holds millions of objects; an action that builds a plan
    allocates hundreds of thousands more, which triggers full collections that scan
    the whole state (measured: a quarter of an adopt on the 7k-operation lab). Memory
    is still freed by reference counting; cycles are collected once the action ends.
    Nested and concurrent actions keep it paused until the last one ends.
    """

    global _gc_pauses
    with _gc_lock:
        _gc_pauses += 1
        if _gc_pauses == 1:
            was_enabled = gc.isenabled()
            gc.disable()
            _local_state["enabled"] = was_enabled
    try:
        yield
    finally:
        with _gc_lock:
            _gc_pauses -= 1
            if _gc_pauses == 0 and _local_state.pop("enabled", True):
                gc.enable()
