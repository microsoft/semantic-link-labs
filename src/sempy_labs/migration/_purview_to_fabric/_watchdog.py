"""A time limit for tool actions, so a stuck step ends with a clear error.

Widget actions run on the kernel thread (see ``run_widget_task``), and while one
runs the tool cannot answer. A step that takes far longer than it should (seen in
Fabric: a read per shortcut for ten minutes) is stopped: an exception is raised in
the thread running it, and when that thread is blocked in a Spark job the session's
running jobs are cancelled so it returns. The action then ends with an error and the
tool is usable again.
"""

import contextlib
import ctypes
import sys
import threading
import time
from typing import Any, Callable, Dict, Iterator, Optional

# Seconds a stopped action has to end before its Spark jobs are cancelled.
SPARK_CANCEL_GRACE_SECONDS = 15.0


class ActionTimedOut(BaseException):
    """Raised in an action's thread when it runs past its time limit.

    A ``BaseException``, so the ``except Exception`` blocks that make reads best
    effort do not swallow it and the step really ends.
    """


def _set_async_exc(thread_id: int, exc: Optional[type]) -> None:
    ctypes.pythonapi.PyThreadState_SetAsyncExc(
        ctypes.c_ulong(thread_id), ctypes.py_object(exc) if exc else None
    )


def _cancel_spark_jobs() -> bool:
    """Cancel this session's running Spark jobs, if Spark is in use."""

    if "pyspark" not in sys.modules:
        return False
    try:
        from pyspark import SparkContext

        context = SparkContext._active_spark_context
        if context is None:
            return False
        context.cancelAllJobs()
        return True
    except Exception:
        return False


@contextlib.contextmanager
def time_limit(
    seconds: Optional[float],
    grace: float = SPARK_CANCEL_GRACE_SECONDS,
    on_stop: Optional[Callable[[], None]] = None,
) -> Iterator[Dict[str, Any]]:
    """Stop the block with :class:`ActionTimedOut` after ``seconds`` (None: no limit).

    ``on_stop`` is called (from another thread) just before the block is stopped.
    Yields a dict that records ``stopped_after`` when the limit was reached.
    """

    info: Dict[str, Any] = {}
    if not seconds:
        yield info
        return
    thread_id = threading.get_ident()
    lock = threading.Lock()
    finished = threading.Event()
    started = time.monotonic()

    def watch():
        if finished.wait(seconds):
            return
        with lock:
            if finished.is_set():
                return
            info["stopped_after"] = time.monotonic() - started
            if on_stop is not None:
                try:
                    on_stop()
                except Exception:
                    pass
            _set_async_exc(thread_id, ActionTimedOut)
        if finished.wait(grace):
            return
        info["spark_cancelled"] = _cancel_spark_jobs()

    watcher = threading.Thread(target=watch, name="pv2fab-time-limit", daemon=True)
    watcher.start()
    try:
        yield info
    finally:
        with lock:
            finished.set()
            if "stopped_after" in info:
                # Not delivered yet (the block ended meanwhile): withdraw it.
                _set_async_exc(thread_id, None)
