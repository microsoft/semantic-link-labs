"""
In-process DAX load engine for the load tester.

Virtual users run on Python threads and issue DAX through the ADOMD.NET
client bundled with semantic-link (pythonnet releases the GIL while .NET
blocks, so queries run concurrently). The model is closed-loop: each user
keeps ``concurrent_queries_per_user`` connections, drains the workload once
per iteration with a rolling queue and then pauses.
"""

import base64
from collections import deque
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import threading
from time import monotonic, perf_counter
from typing import Any, Callable, Optional
import uuid

APPLICATION = "SemanticLinkLabs-LoadTest"
EXECUTIONS_HEADER = (
    "RunId,UserIndex,UserEmail,QueryIndex,Iteration,QuerySeq,StartUtc,EndUtc,"
    "StartTimeMs,DurationMs,Outcome,RowCount,ResponseBytes,ErrorMessage,"
    "ActiveUsersAtStart\n"
)
TRACE_HEADER = (
    "RunId,UtcTimestamp,EventClass,DurationMs,CpuMs,ApplicationName,UserName,"
    "SessionId,RequestId,ActivityId,DatabaseName,TextData\n"
)
# Few, low-volume events: under load the service trace buffer overflows when
# per-query events (VertiPaq SE, query begin/end) are subscribed.
# ExecutionMetrics carries engine CPU/duration and the command's ActivityID.
TRACE_EVENTS = {
    "CommandBegin": [0, 1, 2, 3, 25, 28, 32, 33, 36, 37, 39, 41, 42, 47],
    "CommandEnd": [0, 1, 2, 3, 5, 6, 24, 25, 28, 32, 33, 36, 37, 39, 41, 42, 47],
    "Error": [0, 3, 24, 25, 28, 32, 33, 36, 37, 41, 42],
    "DirectQueryBegin": [
        0,
        2,
        3,
        5,
        6,
        10,
        13,
        24,
        25,
        28,
        32,
        33,
        36,
        37,
        39,
        41,
        42,
        47,
    ],
    "DirectQueryEnd": [
        0,
        2,
        3,
        5,
        6,
        10,
        13,
        24,
        25,
        28,
        32,
        33,
        36,
        37,
        39,
        41,
        42,
        47,
    ],
    # ExecutionMetrics has no time columns; it's stamped on arrival.
    "ExecutionMetrics": [0, 28, 37, 41, 42, 46, 47],
}
_WINDOW_SECONDS = 5
_MAX_ERROR_LENGTH = 500
# When the test ends, users get this long to finish their current query
# before it's cancelled, and then this long before stuck users are abandoned.
_DRAIN_SECONDS = 30
_CANCEL_SECONDS = 10
_CONNECTION_LOST = "timed out or was lost"


@dataclass
class LoadTestConfig:
    """Settings for one load test run."""

    load_test_name: str
    target_workspace: str
    target_dataset: str
    users: list = field(default_factory=lambda: [{}])
    queries: list = field(default_factory=list)
    target_replica: str = ""
    concurrent_users: int = 5
    duration_seconds: int = 60
    user_ramp_time_sec: int = 15
    concurrent_queries_per_user: int = 1
    pause_between_iterations_ms: int = 10000
    pause_between_queries_ms: int = 0
    skip_results: bool = False
    enable_tracing: bool = True
    error_policy: str = "continue"

    @property
    def xmla(self) -> str:
        return f"powerbi://api.powerbi.com/v1.0/myorg/{self.target_workspace}"

    @property
    def endpoint(self) -> str:
        return self.xmla + (f"?{self.target_replica}" if self.target_replica else "")


@dataclass
class RunResult:
    """Outcome of a finished run, as consumed by persistence."""

    run_id: Optional[str]
    staging_id: str
    run_local_dir: str
    csv_path: str
    trace_csv_path: str
    log_file: str
    returncode: int
    started_at: datetime
    ended_at: datetime
    result_envelope: Optional[dict]
    error_envelope: Optional[dict]
    stderr_tail: list


@dataclass
class _Execution:
    user: int
    query: int
    iteration: int
    seq: int
    start_ms: float
    duration_ms: float
    rows: int
    active_users: int
    error: Optional[str]


def make_activity_id(run_id: str, seq: int) -> uuid.UUID:
    """
    Returns a deterministic ActivityID for a run's ``seq``-th query. The first
    12 bytes hash the run ID; the last 4 are ``seq`` big-endian so trace rows
    can be joined back to executions.
    """
    raw = hashlib.md5(run_id.encode("utf-8")).digest()[:12] + seq.to_bytes(4, "big")
    # Same byte layout as .NET's Guid(byte[]) constructor.
    return uuid.UUID(bytes_le=raw)


def _quote(value: str) -> str:
    return '"' + str(value).replace('"', '""') + '"'


def build_connection_string(
    endpoint: str, dataset: str, user: dict, application: str
) -> str:
    """Builds the ADOMD.NET connection string for one virtual user."""
    parts = [
        f"Data Source={_quote(endpoint)}",
        f"Initial Catalog={_quote(dataset)}",
        "Timeout=7200",
        "Connect Timeout=300",
        f"Application Name={_quote(application)}",
    ]
    for key, prop in (
        ("effectiveUserName", "EffectiveUserName"),
        ("customData", "CustomData"),
        ("roles", "Roles"),
    ):
        if user.get(key):
            parts.append(f"{prop}={_quote(user[key])}")
    return ";".join(parts)


def redact(text: str, token: Optional[str] = None) -> str:
    """Removes bearer tokens and passwords from error text."""
    if token:
        text = text.replace(token, "***")
    text = re.sub(r"(?i)password\s*=\s*[^;\r\n]*", "password=***", text)
    return re.sub(r"eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+", "***", text)


def _message(exc: BaseException) -> str:
    return str(getattr(exc, "Message", None) or exc) or type(exc).__name__


def _token_expiry(token: str) -> datetime:
    try:
        payload = token.split(".")[1]
        claims = json.loads(
            base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))
        )
        return datetime.fromtimestamp(int(claims["exp"]), timezone.utc)
    except (IndexError, KeyError, ValueError, TypeError):
        return datetime.now(timezone.utc) + timedelta(minutes=30)


def _seconds_left(token: Any) -> float:
    from System import DateTimeOffset

    try:
        return (token.ExpirationTime - DateTimeOffset.UtcNow).TotalSeconds
    except Exception:
        return 0.0


class TokenCache:
    """
    Access tokens for ADOMD/AMO connections, fetched on the notebook thread.

    In Fabric, fetching a token off the notebook thread can block on the
    Spark gateway, which left every virtual user stuck connecting. Worker
    threads therefore only read the cached token (also as the
    ``OnAccessTokenExpired`` callback); call :meth:`renew` from the notebook
    thread, as the widget does on every poll, to replace it before it expires.
    """

    def __init__(self, fetch: Callable[[Any], Any]):
        self._fetch = fetch
        self._lock = threading.Lock()
        self._token = fetch(None)

    def __call__(self, _: Any = None) -> Any:
        with self._lock:
            return self._token

    def renew(self, margin_seconds: float = 600) -> None:
        if _seconds_left(self._token) > margin_seconds:
            return
        token = self._fetch(None)
        with self._lock:
            self._token = token


def token_factory() -> TokenCache:
    """
    Returns the access token source for ADOMD/AMO connections.

    Uses the Service Principal token provider set with
    ``sempy_labs.service_principal_authentication`` when active, otherwise
    the notebook identity. Must be called on the notebook thread because the
    token provider is a context variable and the first token is fetched now.
    """
    from sempy.fabric._client._utils import _init_analysis_services
    import sempy_labs._authentication as auth

    _init_analysis_services()
    provider = auth.token_provider.get()
    if provider is None:
        from functools import partial
        from sempy.fabric._client._utils import refresh_tom_access_token

        return TokenCache(partial(refresh_tom_access_token, credential=None))

    def refresh(_: Any = None) -> Any:
        import Microsoft.AnalysisServices as AS
        from System import DateTimeOffset

        token = provider(audience="pbi")
        expiry = _token_expiry(token)
        return AS.AccessToken(
            token, DateTimeOffset.FromUnixTimeSeconds(int(expiry.timestamp()))
        )

    return TokenCache(refresh)


def _authenticate(target: Any, refresh: Callable[[Any], Any]) -> None:
    import Microsoft.AnalysisServices as AS
    from System import Func

    target.AccessToken = refresh(None)
    target.OnAccessTokenExpired = Func[AS.AccessToken, AS.AccessToken](
        lambda token: refresh(token)
    )


class AdomdSession:
    """One open ADOMD.NET connection used by a virtual user."""

    def __init__(self, connection_string: str, refresh: Callable[[Any], Any]):
        from Microsoft.AnalysisServices.AdomdClient import AdomdConnection

        self._connection = AdomdConnection(connection_string)
        _authenticate(self._connection, refresh)
        self._command = None
        self._connection.Open()

    def execute(self, query: str, activity_id: uuid.UUID, skip_results: bool) -> int:
        from Microsoft.AnalysisServices.AdomdClient import AdomdCommand
        from System import Guid
        from System.Data import DataTable

        command = AdomdCommand(query, self._connection)
        command.CommandTimeout = 0
        # The service accepts the typed ActivityID but rejects it as a property.
        command.ActivityID = Guid(str(activity_id))
        self._command = command
        try:
            if skip_results:
                command.ExecuteNonQuery()
                return 0
            reader = command.ExecuteReader()
            try:
                # Drain rows in one .NET call rather than one call per row.
                table = DataTable()
                table.Load(reader)
                return table.Rows.Count
            finally:
                reader.Close()
        finally:
            self._command = None
            command.Dispose()

    def query(self, text: str) -> list:
        from Microsoft.AnalysisServices.AdomdClient import AdomdCommand

        command = AdomdCommand(text, self._connection)
        command.CommandTimeout = 120
        reader = command.ExecuteReader()
        try:
            rows = []
            while reader.Read():
                rows.append(
                    [
                        None if reader.IsDBNull(i) else str(reader.GetValue(i))
                        for i in range(reader.FieldCount)
                    ]
                )
            return rows
        finally:
            reader.Close()
            command.Dispose()

    def cancel(self) -> None:
        command = self._command
        if command is not None:
            try:
                command.Cancel()
            except Exception:
                pass

    def close(self) -> None:
        try:
            self._connection.Close()
            self._connection.Dispose()
        except Exception:
            pass


def _trace_events(trace: Any) -> Any:
    """
    Returns a trace's event collection. pythonnet binds ``trace.Events`` to the
    inherited ``Component.Events`` (an EventHandlerList), so read the typed
    property through reflection.
    """
    import clr
    import Microsoft.AnalysisServices.Tabular as TOM

    return (
        clr.GetClrType(TOM.Trace)
        .GetProperty("Events", clr.GetClrType(TOM.TraceEventCollection))
        .GetValue(trace)
    )


def _unsupported_trace_column(message: str, wanted: dict) -> Optional[tuple]:
    """
    Returns the (event id, column id) the service rejected, if it is one of
    the subscribed pairs.
    """
    match = re.search(
        r"event Id=(\d+) does not contain the column Id=(\d+)", message, re.I
    )
    if match is None:
        return None
    event_id, column = int(match.group(1)), int(match.group(2))
    if column not in wanted.get(event_id, (None, []))[1]:
        return None
    return event_id, column


class XmlaTrace:
    """Server trace on the run's endpoint that streams events to a CSV."""

    def __init__(
        self,
        connection_string: str,
        refresh: Callable[[Any], Any],
        run_id: str,
        application: str,
        path: Path,
    ):
        import Microsoft.AnalysisServices.Tabular as TOM

        self._run_id, self._application = run_id, application
        self._lock = threading.Lock()
        self.events = 0
        self.dropped: list[str] = []
        self._file = path.open("a", encoding="utf-8", newline="")
        self._server = TOM.Server()
        self._trace = None
        try:
            _authenticate(self._server, refresh)
            self._server.Connect(connection_string)
            self._trace = self._create(f"SLL_LoadTest_{run_id}")
            self._trace.OnEvent += TOM.TraceEventHandler(self._on_event)
            self._trace.Start()
        except Exception:
            self.close()
            raise

    def _create(self, name: str) -> Any:
        """
        Creates the server trace. The service rejects event/column pairs it
        doesn't support (and names only the first), so drop each rejected
        column and retry rather than losing the whole trace.
        """
        import Microsoft.AnalysisServices as AS
        import Microsoft.AnalysisServices.Tabular as TOM

        wanted = {
            int(getattr(AS.TraceEventClass, event)): (event, list(columns))
            for event, columns in TRACE_EVENTS.items()
        }
        while True:
            trace = self._server.Traces.Add(name)
            events = _trace_events(trace)
            for event_id, (_, columns) in wanted.items():
                event = TOM.TraceEvent(AS.TraceEventClass(event_id))
                for column in columns:
                    event.Columns.Add(AS.TraceColumn(column))
                events.Add(event)
            try:
                trace.Update()
                return trace
            except Exception as exc:
                try:
                    self._server.Traces.Remove(trace)
                except Exception:
                    pass
                rejected = _unsupported_trace_column(_message(exc), wanted)
                if rejected is None:
                    raise
                event_id, column = rejected
                event, columns = wanted[event_id]
                columns.remove(column)
                self.dropped.append(f"{event}.{AS.TraceColumn(column)}")

    @staticmethod
    def _value(args: Any, column: str) -> str:
        import Microsoft.AnalysisServices as AS

        try:
            value = args[getattr(AS.TraceColumn, column)]
        except Exception:
            return ""
        return "" if value is None else str(value)

    def _on_event(self, _sender: Any, args: Any) -> None:
        try:
            application = self._value(args, "ApplicationName")
            # Some events have no ApplicationName; keep them and correlate later.
            if application and application != self._application:
                return
            stamp = None
            for column in ("EndTime", "CurrentTime", "StartTime"):
                text = self._value(args, column)
                if text:
                    try:
                        stamp = (
                            getattr(args, column)
                            .ToUniversalTime()
                            .ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
                        )
                        break
                    except Exception:
                        continue
            stamp = stamp or _utc(datetime.now(timezone.utc))
            fields = [
                self._run_id,
                stamp,
                _csv(str(args.EventClass)),
                self._value(args, "Duration") or "0",
                self._value(args, "CpuTime") or "0",
                _csv(application),
                _csv(self._value(args, "NTUserName")),
                _csv(self._value(args, "SessionID")),
                _csv(self._value(args, "RequestID")),
                _csv(self._value(args, "ActivityID")),
                _csv(self._value(args, "DatabaseName")),
                _csv(self._value(args, "TextData"), limit=None),
            ]
            with self._lock:
                self._file.write(",".join(fields) + "\n")
                self.events += 1
        except Exception:
            pass

    def close(self) -> None:
        if self._trace is not None:
            try:
                self._trace.Stop()
                self._trace.Drop()
            except Exception:
                pass
        try:
            self._server.Disconnect()
            self._server.Dispose()
        except Exception:
            pass
        with self._lock:
            self._file.close()


def _csv(value: Optional[str], limit: Optional[int] = _MAX_ERROR_LENGTH) -> str:
    if not value:
        return ""
    if limit:
        value = value[:limit]
    value = value.replace("\r", " ").replace("\n", " ")
    if any(c in value for c in ', "'):
        value = '"' + value.replace('"', '""') + '"'
    return value


def _utc(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"


def _percentile(values: list, p: float) -> float:
    """Nearest-rank percentile of a sorted list."""
    if not values:
        return 0
    index = max(0, min(len(values) - 1, -(-p * len(values) // 100) - 1))
    return values[int(index)]


def _identity_label(user: dict) -> str:
    if user.get("effectiveUserName"):
        return user["effectiveUserName"]
    return f"cd:{user['customData']}" if user.get("customData") else ""


class LoadTest:
    """
    A background load test. Call ``start``, poll ``snapshot`` until ``done``,
    then read ``result``. ``cancel`` drains gracefully; ``abort`` also cancels
    in-flight commands.
    """

    def __init__(
        self,
        cfg: LoadTestConfig,
        directory: Path,
        log_file: str,
        *,
        run_id: Optional[str] = None,
        connect: Optional[Callable[[str], Any]] = None,
        trace: Optional[Callable[[str, Path], Any]] = None,
        token: Optional[str] = None,
        probe: Optional[Callable[..., dict]] = None,
    ):
        if not cfg.queries:
            raise ValueError("The workload contains no queries.")
        if not cfg.users:
            raise ValueError("Provide at least one identity.")
        self.cfg = cfg
        self.run_id = run_id or f"run-{uuid.uuid4().hex}"
        self.application = f"{APPLICATION}/{self.run_id}"
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.csv_path = self.directory / log_file
        self.trace_path = self.csv_path.with_suffix(".trace.csv")
        self.log_path = self.csv_path.with_suffix(".log")
        self.result_path = self.directory / "result.json"
        self._token = token
        self._tokens: Optional[TokenCache] = None
        if connect is None or (cfg.enable_tracing and trace is None):
            refresh = self._tokens = token_factory()
        if connect is None:

            def connect(connection_string: str) -> AdomdSession:
                return AdomdSession(connection_string, refresh)

        if trace is None and cfg.enable_tracing:

            def trace(connection_string: str, path: Path) -> XmlaTrace:
                return XmlaTrace(
                    connection_string, refresh, self.run_id, self.application, path
                )

        self._connect = connect
        self._trace_factory = trace
        self._probe = probe or probe_identity
        # The first identity's check, made as the warm-up connection.
        self.probe: Optional[dict] = None
        self.slots = [
            cfg.users[i % len(cfg.users)] for i in range(cfg.concurrent_users)
        ]
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._cancelled = threading.Event()
        self._sessions: set = set()
        self._results: list[_Execution] = []
        self._recent: deque = deque()
        self._seq = 0
        self._total = self._errors = self._in_flight = 0
        self._active_users = self._connected = self._connect_failures = 0
        self._connect_errors: list[str] = []
        self._fatal: Optional[str] = None
        self._logged_errors = 0
        self.phase = "Pending"
        self.warnings: list[str] = []
        self.summary: Optional[dict] = None
        self.error: Optional[str] = None
        self.started_at = datetime.now(timezone.utc)
        self.ended_at: Optional[datetime] = None
        self._t0 = monotonic()
        self._thread: Optional[threading.Thread] = None
        self._csv = None
        self._log = None

    # -- lifecycle -----------------------------------------------------------
    def start(self) -> "LoadTest":
        self._thread = threading.Thread(
            target=self._run, name=f"load-test-{self.run_id}", daemon=True
        )
        self._thread.start()
        return self

    def renew_token(self) -> None:
        """Replaces the cached access token before it expires (notebook thread)."""
        if self._tokens is not None:
            try:
                self._tokens.renew()
            except Exception as exc:
                self.log(f"Token renewal failed: {redact(_message(exc), self._token)}")

    def cancel(self) -> None:
        self._cancelled.set()
        self._stop.set()

    def abort(self) -> None:
        """Cancels the run and its in-flight commands."""
        self.cancel()
        with self._lock:
            sessions = list(self._sessions)
        for session in sessions:
            getattr(session, "cancel", lambda: None)()

    @property
    def cancelled(self) -> bool:
        return self._cancelled.is_set()

    def done(self) -> bool:
        return self._thread is not None and not self._thread.is_alive()

    def join(self, timeout: Optional[float] = None) -> bool:
        if self._thread is not None:
            self._thread.join(timeout)
        return self.done()

    # -- logging -------------------------------------------------------------
    def log(self, message: str) -> None:
        line = f"{_utc(datetime.now(timezone.utc))} {redact(message, self._token)}\n"
        with self._lock:
            if self._log is not None and not self._log.closed:
                self._log.write(line)

    # -- run -----------------------------------------------------------------
    def _run(self) -> None:
        cfg = self.cfg
        tracer = None
        timer = threading.Timer(cfg.duration_seconds, self._stop.set)
        timer.daemon = True
        try:
            self._log = self.log_path.open("w", encoding="utf-8")
            self._csv = self.csv_path.open("w", encoding="utf-8", newline="")
            self._csv.write(EXECUTIONS_HEADER)
            self.phase = "Preparing"
            self.log(
                f"Starting {self.run_id}: {len(self.slots)} users, {len(cfg.queries)} queries, "
                f"{cfg.duration_seconds}s, {cfg.concurrent_queries_per_user} concurrent/user, "
                f"pause={cfg.pause_between_iterations_ms}ms/iteration, "
                f"{cfg.pause_between_queries_ms}ms/query, ramp={cfg.user_ramp_time_sec}s, "
                f"replica={cfg.target_replica or 'default'}, skipResults={cfg.skip_results}"
            )
            if cfg.enable_tracing and self._trace_factory is not None:
                self.trace_path.write_text(TRACE_HEADER, encoding="utf-8")
                try:
                    tracer = self._trace_factory(
                        build_connection_string(
                            cfg.endpoint, cfg.target_dataset, {}, self.application
                        ),
                        self.trace_path,
                    )
                    self.log(f"Tracing ApplicationName={self.application}")
                    dropped = getattr(tracer, "dropped", None)
                    if isinstance(dropped, list) and dropped:
                        self.log(
                            "Trace columns unsupported by the service, skipped: "
                            + ", ".join(dropped)
                        )
                except Exception as exc:
                    message = f"Engine trace unavailable: {redact(_message(exc), self._token)}"
                    self.warnings.append(message)
                    self.log(message)
                    self.trace_path.unlink(missing_ok=True)
            self._check_identity()
            # The duration covers the load itself, not the preparation.
            self.started_at = datetime.now(timezone.utc)
            self._t0 = monotonic()
            if not self._stop.is_set():
                timer.start()
                self._ramp()
        except Exception as exc:
            self._fatal = self._fatal or redact(_message(exc), self._token)
            self.log(f"FATAL: {self._fatal}")
        finally:
            timer.cancel()
            self._stop.set()
            if tracer is not None:
                # ExecutionMetrics arrive shortly after each command ends.
                if not self.cancelled and self._fatal is None:
                    self._cancelled.wait(5)
                tracer.close()
                self.log(f"Trace events written: {getattr(tracer, 'events', 0)}")
            self.ended_at = datetime.now(timezone.utc)
            self._finish()

    def _check_identity(self) -> None:
        # Checking the first identity also pays the capacity/model cold start
        # once, before users connect.
        started = perf_counter()
        try:
            self.probe = self._probe(
                self.cfg, self.slots[0], connect=self._connect, token=self._token
            )
        except Exception as exc:
            self.probe = {"ok": False, "error": redact(_message(exc), self._token)}
        took = (perf_counter() - started) * 1000
        if self.probe.get("ok"):
            self.log(f"Identity check connected in {took:.0f} ms")
        else:
            self.log(
                f"Identity check failed after {took:.0f} ms ({self.probe.get('error')}); continuing"
            )

    def _ramp(self) -> None:
        cfg, count = self.cfg, len(self.slots)
        interval = (
            cfg.user_ramp_time_sec / (count - 1)
            if count > 1 and cfg.user_ramp_time_sec > 0
            else 0
        )
        threads = [
            threading.Thread(
                target=self._user,
                args=(i, i * interval),
                name=f"load-user-{i}",
                daemon=True,
            )
            for i in range(count)
        ]
        self.phase = "Connecting"
        for thread in threads:
            thread.start()
        while not self._stop.is_set():
            with self._lock:
                if self._connected + self._connect_failures >= count:
                    break
            self._stop.wait(0.25)
        with self._lock:
            connected, failures, errors = (
                self._connected,
                self._connect_failures,
                list(self._connect_errors),
            )
        self.log(f"Ramp complete: {connected}/{count} users connected")
        if connected == 0 and not self._stop.is_set():
            detail = "\n".join(errors)
            raise RuntimeError(
                f"No users connected ({failures} of {count} failed)."
                + (f"\n{detail}" if detail else "")
            )
        if connected:
            self.phase = "Steady"
        self._drain(threads)

    def _drain(self, threads: list) -> None:
        """
        Waits for the users to stop. A query still running after
        ``_DRAIN_SECONDS`` is cancelled, and users still busy (for example
        opening a connection, which can't be cancelled) after a further
        ``_CANCEL_SECONDS`` are abandoned so the test always ends.
        """
        self._stop.wait()
        self.phase = "Finishing"
        deadline = monotonic() + _DRAIN_SECONDS
        for thread in threads:
            thread.join(max(0.0, deadline - monotonic()))
        busy = [thread for thread in threads if thread.is_alive()]
        if not busy:
            return
        self.log(
            f"{len(busy)} users still busy {_DRAIN_SECONDS}s after the end; cancelling their queries"
        )
        with self._lock:
            sessions = list(self._sessions)
        for session in sessions:
            getattr(session, "cancel", lambda: None)()
        deadline = monotonic() + _CANCEL_SECONDS
        for thread in busy:
            thread.join(max(0.0, deadline - monotonic()))
        stuck = sum(thread.is_alive() for thread in busy)
        if stuck:
            message = (
                f"{stuck} virtual users didn't stop (still connecting or waiting for "
                "the service) and were abandoned; the results include only finished queries."
            )
            self.warnings.append(message)
            self.log(message)

    def _open(self, user: dict) -> Any:
        session = self._connect(
            build_connection_string(
                self.cfg.endpoint, self.cfg.target_dataset, user, self.application
            )
        )
        with self._lock:
            self._sessions.add(session)
        return session

    def _close(self, session: Any) -> None:
        with self._lock:
            self._sessions.discard(session)
        try:
            session.close()
        except Exception:
            pass

    def _user(self, index: int, delay: float) -> None:
        if delay and self._stop.wait(delay):
            return
        cfg, user = self.cfg, self.slots[index]
        sessions: list = []
        try:
            for _ in range(cfg.concurrent_queries_per_user):
                sessions.append(self._open(user))
        except Exception as exc:
            message = redact(_message(exc), self._token)
            with self._lock:
                self._connect_failures += 1
                if len(self._connect_errors) < 5:
                    self._connect_errors.append(message)
            self.log(
                f"User {index} ({_identity_label(user) or 'slot ' + str(index)}) failed to connect: {message}"
            )
            for session in sessions:
                self._close(session)
            return
        with self._lock:
            self._connected += 1
            self._active_users += 1
        pool = (
            ThreadPoolExecutor(
                cfg.concurrent_queries_per_user - 1,
                thread_name_prefix=f"load-user-{index}",
            )
            if cfg.concurrent_queries_per_user > 1
            else None
        )
        try:
            iteration = 0
            while not self._stop.is_set():
                iteration += 1
                self._iteration(index, user, iteration, sessions, pool)
                if self._stop.wait(cfg.pause_between_iterations_ms / 1000):
                    break
        finally:
            if pool is not None:
                pool.shutdown(wait=True)
            for session in sessions:
                self._close(session)

    def _iteration(
        self, index: int, user: dict, iteration: int, sessions: list, pool
    ) -> None:
        pending = deque(range(len(self.cfg.queries)))
        lock = threading.Lock()

        def worker(slot: int) -> None:
            # Rolling drain: a connection takes the next query as soon as it
            # is free, so one slow query never blocks the others.
            while not self._stop.is_set():
                with lock:
                    if not pending:
                        return
                    query = pending.popleft()
                if (
                    self._query(index, user, iteration, query, sessions, slot)
                    and self.cfg.pause_between_queries_ms
                ):
                    self._stop.wait(self.cfg.pause_between_queries_ms / 1000)

        if pool is None:
            worker(0)
            return
        futures = [pool.submit(worker, slot) for slot in range(1, len(sessions))]
        try:
            worker(0)
        finally:
            wait(futures)

    def _query(
        self,
        index: int,
        user: dict,
        iteration: int,
        query: int,
        sessions: list,
        slot: int,
    ) -> bool:
        result = self._execute(index, iteration, query, sessions[slot])
        if result.error and _CONNECTION_LOST in result.error:
            self._record(result, user)
            self.log(
                f"User {index} query {query} iteration {iteration}: connection lost, reconnecting"
            )
            try:
                replacement = self._open(user)
            except Exception as exc:
                self._fail(f"Reconnect failed for user {index}: {_message(exc)}")
                return False
            self._close(sessions[slot])
            sessions[slot] = replacement
            result = self._execute(index, iteration, query, replacement)
        self._record(result, user)
        if result.error:
            if self._logged_errors < 100:
                self._logged_errors += 1
                self.log(
                    f"User {index} query {query} iteration {iteration} failed: {result.error}"
                )
            if self.cfg.error_policy == "abort":
                self._fail(f"Query {query} failed for user {index}: {result.error}")
            return False
        return True

    def _execute(
        self, index: int, iteration: int, query: int, session: Any
    ) -> _Execution:
        with self._lock:
            self._seq += 1
            seq = self._seq
            self._in_flight += 1
            active = self._active_users
        start_ms = round((monotonic() - self._t0) * 1000)
        error, rows = None, 0
        started = perf_counter()
        try:
            rows = session.execute(
                self.cfg.queries[query],
                make_activity_id(self.run_id, seq),
                self.cfg.skip_results,
            )
        except Exception as exc:
            error = redact(_message(exc), self._token)[:_MAX_ERROR_LENGTH]
        finally:
            duration = (perf_counter() - started) * 1000
            with self._lock:
                self._in_flight -= 1
        return _Execution(
            index, query, iteration, seq, start_ms, duration, rows or 0, active, error
        )

    def _record(self, result: _Execution, user: dict) -> None:
        start = self.started_at + timedelta(milliseconds=result.start_ms)
        line = ",".join(
            [
                self.run_id,
                str(result.user),
                _csv(_identity_label(user)),
                str(result.query),
                str(result.iteration),
                str(result.seq),
                _utc(start),
                _utc(start + timedelta(milliseconds=result.duration_ms)),
                f"{result.start_ms:.0f}",
                f"{result.duration_ms:.1f}",
                "Error" if result.error else "Success",
                str(result.rows),
                "-1",
                _csv(result.error),
                str(result.active_users),
            ]
        )
        with self._lock:
            self._total += 1
            self._results.append(result)
            if result.error:
                self._errors += 1
            else:
                self._recent.append((monotonic(), result.duration_ms))
            if self._csv is not None and not self._csv.closed:
                self._csv.write(line + "\n")

    def _fail(self, message: str) -> None:
        with self._lock:
            if self._fatal is None:
                self._fatal = redact(message, self._token)
        self._stop.set()

    # -- reporting -----------------------------------------------------------
    def snapshot(self) -> dict:
        """Live progress: counters plus throughput and latency over the last 5 s."""
        now = monotonic()
        elapsed = now - self._t0
        with self._lock:
            while self._recent and self._recent[0][0] < now - _WINDOW_SECONDS:
                self._recent.popleft()
            durations = sorted(d for _, d in self._recent)
            if self._csv is not None and not self._csv.closed:
                self._csv.flush()
            successful = self._total - self._errors
            phase = self.phase
            if phase == "Connecting":
                phase = f"Connecting users ({self._connected} of {len(self.slots)})"
            snapshot = {
                "elapsed": round(elapsed, 1) if self.phase != "Preparing" else 0.0,
                "phase": phase,
                "probe": self.probe,
                "activeUsers": self._active_users,
                "targetUsers": len(self.slots),
                "successful": successful,
                "failed": self._errors,
                "inFlight": self._in_flight,
            }
        window = min(_WINDOW_SECONDS, max(elapsed, 1e-3))
        snapshot.update(
            qps=round(len(durations) / window, 2),
            durationMsP50=round(_percentile(durations, 50), 1),
            durationMsP95=round(_percentile(durations, 95), 1),
            durationMsP99=round(_percentile(durations, 99), 1),
            durationSamples=len(durations),
        )
        return snapshot

    def _stats(self, total_ms: float) -> dict:
        results = list(self._results)
        ok = [r for r in results if r.error is None]
        failed = [r for r in results if r.error is not None]
        durations = sorted(r.duration_ms for r in ok)
        stats = {
            "totalDurationMs": round(total_ms),
            "users": len(self.slots),
            "queriesPerIteration": len(self.cfg.queries),
            "totalExecutions": len(results),
            "successfulExecutions": len(ok),
            "failedExecutions": len(failed),
            "maxIteration": max((r.iteration for r in results), default=0),
            "qps": round(len(ok) / (total_ms / 1000), 1) if total_ms > 0 else 0,
            "logFile": str(self.csv_path),
        }
        if durations:
            stats["duration"] = {
                "min": round(durations[0]),
                "max": round(durations[-1]),
                "mean": round(sum(durations) / len(durations)),
                "median": round(_percentile(durations, 50)),
                "p95": round(_percentile(durations, 95)),
                "p99": round(_percentile(durations, 99)),
            }
        per_user: dict[int, list] = {}
        for r in results:
            per_user.setdefault(r.user, []).append(r)
        stats["perUser"] = [
            {
                "userIndex": user,
                "iterations": max(r.iteration for r in rows),
                "executions": len(rows),
                "errors": sum(r.error is not None for r in rows),
                "meanDurationMs": round(
                    sum(r.duration_ms for r in rows if r.error is None)
                    / max(1, sum(r.error is None for r in rows))
                ),
            }
            for user, rows in sorted(per_user.items())
        ]
        if failed:
            stats["sampleErrors"] = [
                {
                    "UserIndex": r.user,
                    "QueryIndex": r.query,
                    "Iteration": r.iteration,
                    "Error": r.error,
                }
                for r in failed[:5]
            ]
        seconds: dict[int, list] = {}
        for r in ok:
            seconds.setdefault(int(r.start_ms // 1000), []).append(r.duration_ms)
        stats["timeline"] = [
            {
                "second": second,
                "count": len(values),
                "meanMs": round(sum(values) / len(values)),
                "p50Ms": round(_percentile(sorted(values), 50)),
                "p95Ms": round(_percentile(sorted(values), 95)),
                "maxMs": round(max(values)),
            }
            for second, values in sorted(seconds.items())
        ]
        return stats

    def _finish(self) -> None:
        total_ms = (
            (self.ended_at or datetime.now(timezone.utc)) - self.started_at
        ).total_seconds() * 1000
        with self._lock:
            if self._csv is not None:
                self._csv.close()
        stats = self._stats(total_ms)
        self.summary = stats
        if not stats["totalExecutions"] and not self._fatal:
            with self._lock:
                connected, errors = self._connected, list(self._connect_errors)
            self.warnings.append(
                f"No queries ran: {connected} of {len(self.slots)} virtual users connected."
                + (f" First connection error: {errors[0]}" if errors else "")
            )
        self.error = self._fatal
        self.phase = (
            "Failed" if self._fatal else "Cancelled" if self.cancelled else "Done"
        )
        try:
            full = {
                **stats,
                "executions": [
                    {
                        "t": r.start_ms,
                        "ms": round(r.duration_ms),
                        "u": r.user,
                        "q": r.query,
                    }
                    for r in sorted(
                        (r for r in self._results if r.error is None),
                        key=lambda r: r.start_ms,
                    )
                ],
            }
            self.result_path.write_text(json.dumps(full, indent=2), encoding="utf-8")
        except OSError as exc:
            self.warnings.append(f"Could not write result.json: {exc}")
        self.log(
            f"{self.phase}: {stats['totalExecutions']} executions in {total_ms / 1000:.1f}s"
        )
        with self._lock:
            if self._log is not None:
                self._log.close()

    def result(self) -> RunResult:
        """The finished run in the shape persistence expects."""
        if not self.done():
            raise RuntimeError("The load test is still running.")
        return RunResult(
            run_id=self.run_id,
            staging_id=self.directory.name,
            run_local_dir=str(self.directory),
            csv_path=str(self.csv_path),
            trace_csv_path=str(self.trace_path),
            log_file=self.csv_path.name,
            returncode=(
                130 if self.cancelled and not self.error else (1 if self.error else 0)
            ),
            started_at=self.started_at,
            ended_at=self.ended_at or datetime.now(timezone.utc),
            result_envelope={
                "type": "result",
                "resultFile": str(self.result_path),
                "summary": self.summary,
            },
            error_envelope=(
                {"type": "error", "message": self.error} if self.error else None
            ),
            stderr_tail=[],
        )


_IDENTITY_QUERY = (
    'EVALUATE ROW("UserPrincipalName", USERPRINCIPALNAME(), "CustomData", CUSTOMDATA())'
)
_ACTIVE_ROLES_QUERY = "SELECT [CATALOG_NAME], [ROLES] FROM $SYSTEM.DBSCHEMA_CATALOGS"
_MODEL_ROLES_QUERY = "SELECT [Name] FROM $SYSTEM.TMSCHEMA_ROLES"
_SESSION_PROPERTIES = ("customdata=", "effectiveusername=", "username=")


def _active_roles(session: Any, dataset: str) -> list[str]:
    rows = session.query(_ACTIVE_ROLES_QUERY)
    match = next((r for r in rows if (r[0] or "").lower() == dataset.lower()), None)
    if match is None and len(rows) == 1:
        match = rows[0]
    if match is None:
        raise RuntimeError(f"$SYSTEM.DBSCHEMA_CATALOGS has no row for '{dataset}'.")
    entries = [e.strip() for e in (match[1] or "").split(",") if e.strip()]
    # Administrators see "*" plus every role, none of which filters data.
    if "*" in entries:
        return ["*"]
    return [e for e in entries if not e.lower().startswith(_SESSION_PROPERTIES)]


def probe_identity(
    cfg: LoadTestConfig,
    user: dict,
    *,
    connect: Optional[Callable[[str], Any]] = None,
    token: Optional[str] = None,
) -> dict:
    """
    Connects as one virtual user and reports what the model applies:
    ``userPrincipalName``/``customData`` (DAX), ``activeRoles`` (``"*"`` means
    administrator, so RLS is not applied) and ``modelRoles``.
    """
    if connect is None:
        refresh = token_factory()

        def connect(connection_string: str) -> AdomdSession:
            return AdomdSession(connection_string, refresh)

    def connection_string(identity: dict) -> str:
        return build_connection_string(
            cfg.endpoint, cfg.target_dataset, identity, f"{APPLICATION}/probe"
        )

    configured = {
        key: user.get(key) or "" for key in ("effectiveUserName", "customData", "roles")
    }
    info: dict = {
        "ok": False,
        "configured": configured,
        "endpoint": cfg.endpoint,
        "dataset": cfg.target_dataset,
    }
    session = None
    try:
        try:
            started = perf_counter()
            session = connect(connection_string(user))
            info["connectMs"] = round((perf_counter() - started) * 1000, 1)
            rows = session.query(_IDENTITY_QUERY)
            if rows:
                info["userPrincipalName"], info["customData"] = rows[0][0], rows[0][1]
            info["ok"] = True
        except Exception as exc:
            info["error"] = redact(_message(exc), token)
            info["errorType"] = type(exc).__name__
        if info["ok"]:
            try:
                info["activeRoles"] = _active_roles(session, cfg.target_dataset)
            except Exception as exc:
                info["activeRolesError"] = redact(_message(exc), token)
        try:
            if any(configured.values()):
                # Impersonation drops admin rights; list roles as the caller.
                plain = connect(connection_string({}))
                try:
                    names = plain.query(_MODEL_ROLES_QUERY)
                finally:
                    plain.close()
            elif info["ok"]:
                names = session.query(_MODEL_ROLES_QUERY)
            else:
                raise RuntimeError("could not connect")
            info["modelRoles"] = sorted(
                (r[0] for r in names if r and r[0]), key=str.lower
            )
        except Exception as exc:
            # A server error here almost always means missing write/admin rights.
            prefix = (
                "Listing roles needs write or admin permission on the model: "
                if type(exc).__name__ == "AdomdErrorResponseException"
                else ""
            )
            info["modelRolesError"] = prefix + redact(_message(exc), token)
    finally:
        if session is not None:
            session.close()
    return info
