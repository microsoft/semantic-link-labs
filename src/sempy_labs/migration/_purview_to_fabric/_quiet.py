"""Silences Semantic Link Labs status prints during the tool's internal calls.

Helpers such as ``save_as_delta_table`` and ``apply_tags`` print a status line
per call. The tool makes hundreds of those calls per action and reports outcomes
in its own widget, so the lines would push the widget out of view. Errors are
raised as exceptions and are not affected.

Widget actions keep incidental Python output and warnings in a bounded, redacted
diagnostic buffer instead of the notebook cell. No Spark log level is changed.

Semantic Link logs every failed REST call with its traceback. In a Fabric notebook
those records go to Fabric's telemetry; elsewhere (a workstation) its logger has no
handler, so Python prints them to stderr, including expected answers the tool
handles, such as 404 for an item that no longer exists. While the tool works, such
records are dropped when nothing but that stderr fallback would receive them.
"""

import io
import logging
import sys
import threading
import warnings
from contextlib import contextmanager
from typing import Any, Iterator, Optional, TextIO

_LOCK = threading.Lock()
_DEPTH = 0
_SAVED = None
_SAVED_ERR = None
_CAPTURE = None
_LOG_DEPTH = 0
SEMPY_LOGGER = "SemPy"


class _Drop(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        return False


_DROP = _Drop()
_CAPTURE_LOCK = threading.RLock()


class _CapturedOutput(io.StringIO):
    """Bound dependency output without filling notebook memory."""

    limit = 16_384

    def __init__(self) -> None:
        super().__init__()
        self.truncated = False
        self._write_lock = threading.Lock()

    def write(self, text: str) -> int:
        with self._write_lock:
            remaining = self.limit - self.tell()
            super().write(text[: max(0, remaining)])
            self.truncated |= len(text) > remaining
        return len(text)

    def diagnostic(self) -> str:
        from ._redaction import redact_text, sanitize_url

        text = self.getvalue()
        if self.truncated:
            # Do not export a secret cut in half at the buffer's boundary.
            text = text.rsplit("\n", 1)[0] if "\n" in text else ""
        text, _ = redact_text(text)
        return sanitize_url(text).strip() + (
            "\n[Further output omitted]" if self.truncated else ""
        )


@contextmanager
def capture_output() -> Iterator[_CapturedOutput]:
    """Keep action prints and warnings in diagnostics, not below the widget.

    Stream swaps are shared with ``quiet_output`` so overlapping worker helpers
    cannot restore a discarded action buffer after the action ends.
    """

    with _CAPTURE_LOCK:
        output = _CapturedOutput()
        with _redirected_output(output):
            with warnings.catch_warnings():
                warnings.simplefilter("always")

                def showwarning(
                    message: Warning | str,
                    category: type[Warning],
                    filename: str,
                    lineno: int,
                    file: Optional[TextIO] = None,
                    line: Optional[str] = None,
                ) -> None:
                    output.write(f"{category.__name__}: {message}\n")

                warnings.showwarning = showwarning
                yield output


def _only_last_resort(logger: logging.Logger) -> bool:
    """Whether the logger's records reach no handler but Python's stderr fallback."""

    current: Any = logger
    while current is not None:
        if current.handlers:
            return False
        if not current.propagate:
            return True
        current = current.parent
    return True


@contextmanager
def quiet_logs() -> Iterator[None]:
    """Drop Semantic Link's log records while inside, when they would only be printed
    to stderr (never when a handler, such as Fabric telemetry, receives them)."""

    global _LOG_DEPTH
    logger = logging.getLogger(SEMPY_LOGGER)
    with _LOCK:
        if _LOG_DEPTH == 0 and _only_last_resort(logger):
            logger.addFilter(_DROP)
        _LOG_DEPTH += 1
    try:
        yield
    finally:
        with _LOCK:
            _LOG_DEPTH -= 1
            if _LOG_DEPTH == 0:
                logger.removeFilter(_DROP)


IDENTITY_LOGGERS = ("azure.identity", "msal")
_IDENTITY_DEPTH = 0
_IDENTITY_LEVELS: dict = {}


@contextmanager
def quiet_identity_logs() -> Iterator[None]:
    """Keep azure-identity's warnings about a failed token request (for example
    "DeviceCodeCredential.get_token failed: AADSTS...") out of the notebook's output
    while the tool asks for a token: the tool reports the failure itself, and a line
    printed below the widget stays there after a later sign-in succeeds."""

    global _IDENTITY_DEPTH
    loggers = [logging.getLogger(name) for name in IDENTITY_LOGGERS]
    with _LOCK:
        if _IDENTITY_DEPTH == 0:
            for logger in loggers:
                _IDENTITY_LEVELS[logger.name] = logger.level
                logger.setLevel(logging.ERROR)
        _IDENTITY_DEPTH += 1
    try:
        yield
    finally:
        with _LOCK:
            _IDENTITY_DEPTH -= 1
            if _IDENTITY_DEPTH == 0:
                for logger in loggers:
                    logger.setLevel(_IDENTITY_LEVELS.pop(logger.name, logging.NOTSET))


class _Sink(io.TextIOBase):
    def __init__(self, stream: str, original: TextIO) -> None:
        self.stream = stream
        self.original = original

    def write(self, text: str) -> int:
        with _LOCK:
            if _CAPTURE is not None:
                _CAPTURE.write(text)
            elif _DEPTH == 0:
                # A dependency may have bound a logging handler to this stream.
                self.original.write(text)
            elif self.stream == "stderr" and _SAVED_ERR is not None:
                _SAVED_ERR.write(text)
        return len(text)


@contextmanager
def _redirected_output(output: Optional[_CapturedOutput] = None) -> Iterator[None]:
    global _DEPTH, _SAVED, _SAVED_ERR, _CAPTURE
    with _LOCK:
        if _DEPTH == 0:
            _SAVED, _SAVED_ERR = sys.stdout, sys.stderr
            sys.stdout, sys.stderr = _Sink("stdout", _SAVED), _Sink(
                "stderr", _SAVED_ERR
            )
        previous = _CAPTURE
        if output is not None:
            _CAPTURE = output
        _DEPTH += 1
    try:
        yield
    finally:
        with _LOCK:
            if output is not None:
                _CAPTURE = previous
            _DEPTH -= 1
            if _DEPTH == 0:
                sys.stdout, sys.stderr = _SAVED, _SAVED_ERR
                _SAVED = _SAVED_ERR = None


@contextmanager
def quiet_output() -> Iterator[None]:
    """Discard helper prints, or capture them during a widget action.

    The first entry swaps the streams and the last exit restores them, including
    when a background helper outlives the widget action that started it.
    """

    with _redirected_output(), quiet_logs():
        yield
