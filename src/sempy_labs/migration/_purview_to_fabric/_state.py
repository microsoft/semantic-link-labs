"""Migration-state stores.

All stores persist the same versioned contract (``_contract``):

* :class:`LakehouseStateStore` - Delta tables in a Fabric lakehouse (Spark in a
  PySpark notebook, ``deltalake`` in a Python notebook, as
  :func:`sempy_labs._helper_functions.save_as_delta_table` does). Rows are only
  ever appended, so every revision of every record stays in the history.
* :class:`JsonFileStateStore` - one JSON document per migration in a local
  folder, for running outside Fabric. Superseded revisions are kept in the
  document's ``superseded`` section.
* :class:`MemoryStateStore` - for tests and previews.
"""

import concurrent.futures
import contextlib
import copy
import json
import os
import re
import threading
import time
from typing import Any, Callable, Dict, List, Optional
from uuid import UUID

from sempy_labs.migration._purview_to_fabric._contract import (
    COLLECTIONS,
    CONTRACT_NAME,
    SOURCE_COLLECTIONS,
    CONTRACT_VERSION,
    LAZY_COLLECTIONS,
    MigrationState,
    StateCompatibilityError,
    check_document,
    utc_now,
)
from sempy_labs.migration._purview_to_fabric._quiet import quiet_output


class LeaseUnavailableError(Exception):
    """Exclusive execution of an operation cannot be established.

    ``technical`` keeps the underlying error (for example a Spark or Java message)
    for the log and the technical details; the message itself is plain text."""

    def __init__(self, message: str, technical: Optional[str] = None):
        super().__init__(message)
        self.technical = technical


def _environment_onelake_endpoint() -> str:
    """The OneLake endpoint of the Fabric environment (prod, Daily, DXT, MSIT, ...)
    outside a notebook runtime. Semantic Link resolves the Fabric REST host from the
    same context, so state and API calls always target the same environment."""

    try:
        from fabric.analytics.environment.context import FabricContext

        endpoint = FabricContext().onelake_endpoint
    except Exception as exc:
        raise RuntimeError(
            "The Fabric environment's OneLake endpoint could not be determined, so "
            "the migration state cannot be opened outside a Fabric notebook."
        ) from exc
    if not endpoint:
        raise RuntimeError(
            "The Fabric environment has no OneLake endpoint, so the migration state "
            "cannot be opened outside a Fabric notebook."
        )
    return endpoint


_JAVA_FRAME = re.compile(r"^\s*(at |Trace:|py4j\.|\.\.\. \d+ more|Caused by:)")


def exception_text(exc: BaseException, limit: int = 600) -> str:
    """An exception's message, safe to call on any exception: a py4j error whose Java
    side can no longer be read (seen in Fabric: 'An error occurred while calling
    oNNNN.toString') gives its type name. Java stack frames are left out."""

    try:
        text = str(exc)
    except Exception:
        text = ""
    if not text:
        try:
            java = getattr(exc, "java_exception", None)
            text = str(java.getMessage()) if java is not None else ""
        except Exception:
            text = ""
    lines = [
        line.rstrip()
        for line in (text or type(exc).__name__).splitlines()
        if line.strip() and not _JAVA_FRAME.match(line)
    ]
    return " ".join(lines)[:limit] or type(exc).__name__


class UnsupportedTableError(Exception):
    """A state table uses a Delta feature the installed reader cannot read."""


def classify_read_error(exc: BaseException) -> str:
    """Why the migration state could not be read: ``"feature"`` (a Delta table feature
    the installed reader does not support), ``"package"`` (a package is missing),
    ``"access"`` (storage denied access) or ``"other"``."""

    name = type(exc).__name__
    text = str(exc).lower()
    if isinstance(exc, UnsupportedTableError) or name == "DeltaProtocolError":
        return "feature"
    if "reader features" in text or "not yet supported by the deltalake" in text:
        return "feature"
    if isinstance(exc, ImportError):
        return "package"
    if isinstance(exc, PermissionError):
        return "access"
    if any(
        k in text
        for k in (
            "403",
            "401",
            "forbidden",
            "unauthorized",
            "authorizationpermissionmismatch",
            "authorizationfailure",
            "permission",
            "access denied",
        )
    ):
        return "access"
    return "other"


def _sql_literal(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def _query_delta(table: Any, filters: List[tuple], columns: Optional[List[str]]):
    """Read a Delta table with deltalake's query engine (DataFusion), which applies
    deletion vectors; its pyarrow reader refuses tables that have them (every table
    Fabric Spark creates has the feature enabled)."""

    import pandas as pd
    import pyarrow as pa

    try:
        from deltalake import QueryBuilder
    except ImportError as exc:
        raise UnsupportedTableError(
            "The migration state uses Delta deletion vectors, which this version of "
            "the 'deltalake' package cannot read: pip install -U \"deltalake>=1.6\"."
        ) from exc
    clauses = []
    for column, op, value in filters:
        if op == "in":
            values = list(value)
            if not values:
                return pd.DataFrame(columns=columns or None)
            clauses.append(
                f'"{column}" IN ({", ".join(_sql_literal(v) for v in values)})'
            )
        else:
            clauses.append(f'"{column}" = {_sql_literal(value)}')
    select = ", ".join(f'"{c}"' for c in columns) if columns else "*"
    sql = f"SELECT {select} FROM state" + (
        f" WHERE {' AND '.join(clauses)}" if clauses else ""
    )
    reader = QueryBuilder().register("state", table).execute(sql)
    return pa.table(reader).to_pandas()


def _read_delta(
    path: str, storage_options, filters: List[tuple], columns=None, table=None
):
    """Rows of a Delta table as a pandas frame, read with deltalake (``table``: the
    table already opened)."""

    if table is None:
        from deltalake import DeltaTable

        table = DeltaTable(path, storage_options=storage_options)
    if _reader_features(table):
        return _query_delta(table, filters, columns)
    return table.to_pandas(filters=filters or None, columns=columns)


def _frame_rows(frame: Any) -> List[Dict[str, Any]]:
    """A pandas frame's rows as dicts of Python values; several times faster than
    ``to_dict(orient="records")`` on the hundreds of thousands of source rows."""

    columns = [str(c) for c in frame.columns]
    if not len(frame):
        return []
    values = [frame[c].tolist() for c in frame.columns]
    return [dict(zip(columns, row)) for row in zip(*values)]


def _decode_records(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The records of saved rows (their ``record_json``), decoded in one parse; a row
    that does not decode is named."""

    texts = [row["record_json"] for row in rows]
    if not texts:
        return []
    try:
        if all(isinstance(t, str) for t in texts):
            found = json.loads("[" + ",".join(texts) + "]")
            if len(found) == len(texts) and all(isinstance(r, dict) for r in found):
                return found
    except ValueError:
        pass
    records = []
    for row in rows:
        try:
            records.append(json.loads(row["record_json"]))
        except (TypeError, ValueError) as exc:
            raise StateCompatibilityError(
                f"Record '{row['record_id']}' of the saved state is corrupted."
            ) from exc
    return records


def _arrow_on(spark: Any) -> None:
    """Convert between pandas and Spark through Arrow (row by row, the inventory's
    hundreds of thousands of rows take many seconds); Spark falls back by itself."""

    try:
        conf = spark.conf
        if str(conf.get("spark.sql.execution.arrow.pyspark.enabled", "false")) != (
            "true"
        ):
            conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
            conf.set("spark.sql.execution.arrow.pyspark.fallback.enabled", "true")
    except Exception:
        pass


def _spark_to_pandas(frame: Any) -> Any:
    _arrow_on(getattr(frame, "sparkSession", None))
    return frame.toPandas()


def _reader_features(table: Any) -> set:
    try:
        return set(table.protocol().reader_features or [])
    except Exception:
        return set()


def _lease(migration_id, op_id, owner, actor, now, ttl_seconds) -> Dict[str, Any]:
    return {
        "migration_id": migration_id,
        "op_id": op_id,
        "owner": owner,
        "actor": actor,
        "acquired_at": float(now),
        "expires_at": float(now + ttl_seconds),
    }


@contextlib.contextmanager
def _file_lock(path: str, timeout: float = 30.0, stale_after: float = 120.0):
    """An exclusive lock file (``O_CREAT | O_EXCL``) held for a short critical section."""

    deadline = time.time() + timeout
    while True:
        try:
            handle = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.close(handle)
            break
        except (FileExistsError, PermissionError):
            # Windows reports a lock file that is being deleted as PermissionError.
            try:
                if time.time() - os.path.getmtime(path) > stale_after:
                    os.remove(path)  # left behind by a crashed process
                    continue
            except OSError:
                pass
            if time.time() > deadline:
                raise LeaseUnavailableError(
                    f"The state lock '{path}' could not be acquired."
                )
            time.sleep(0.05)
    try:
        yield
    finally:
        try:
            os.remove(path)
        except OSError:
            pass


SIDECAR_COLLECTIONS = ("source_objects", "relationships", "plans")
# What other sessions (people and agents) add for review.
REVIEW_TABLES = ("proposals", "comments")


def merge_documents(stored: Dict[str, Any], state: MigrationState) -> Dict[str, Any]:
    """The stored document with this session's changed records applied.

    Another session's newer revision is never overwritten by a stale copy:
    only records changed in this session are written, and only when their
    revision is not older than the stored one.
    """

    merged = state.to_document()
    for name in COLLECTIONS:
        merged[name] = merge_collection(stored.get(name, []), state, name)
    superseded = {}
    for source in (stored.get("superseded") or {}, merged.get("superseded") or {}):
        for name, records in source.items():
            bucket = superseded.setdefault(name, {})
            for record in records:
                bucket[(record.get("record_id"), record.get("revision"))] = record
    if superseded:
        merged["superseded"] = {
            name: list(b.values()) for name, b in superseded.items()
        }
    return merged


def merge_collection(
    stored: List[Dict[str, Any]], state: MigrationState, name: str
) -> List[Dict[str, Any]]:
    """One collection of a stored document with this session's changes applied."""

    by_id = {r["record_id"]: r for r in stored if isinstance(r, dict)}
    dirty = state.dirty_ids(name)
    for record_id, ours in state.collections[name].items():
        theirs = by_id.get(record_id)
        if theirs is None or (
            record_id in dirty
            and int(ours.get("revision", 1)) >= int(theirs.get("revision", 1))
        ):
            by_id[record_id] = ours
    return [by_id[k] for k in sorted(by_id)]


# Store calls are timed as phases of the widget's action (support diagnostics).
_TIMED_CALLS = {
    "load": "store.read",
    "load_collections": "store.read",
    "load_plan_operations": "store.read_plan_operations",
    "load_plan_operation_index": "store.read_plan_operations",
    "latest_record": "store.read",
    "review_versions": "store.read",
    "list_migrations": "store.read",
    "save": "store.write",
    "write_read_model": "store.write_read_model",
    "claim": "store.lease",
    "release": "store.lease",
}


class StateStore:
    """Interface of a migration-state store."""

    description = "migration state"

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        from sempy_labs.migration._purview_to_fabric._timings import timed

        for name, label in _TIMED_CALLS.items():
            fn = cls.__dict__.get(name)
            if callable(fn) and not getattr(fn, "_pv2fab_timed", False):
                wrapped = timed(label)(fn)
                wrapped._pv2fab_timed = True
                setattr(cls, name, wrapped)

    def claim(
        self,
        migration_id: str,
        op_id: str,
        owner: str,
        actor: Optional[str],
        ttl_seconds: float = 900,
    ) -> Dict[str, Any]:
        """Claim exclusive execution of one operation (FR-14).

        Returns the current lease holder; the claim succeeded only if its
        ``owner`` is ``owner``. An expired lease can be taken over.

        Raises
        ------
        LeaseUnavailableError
            When the store cannot provide exclusive claims.
        """

        raise LeaseUnavailableError(
            f"The {self.description} cannot coordinate execution."
        )

    def release(self, migration_id: str, op_id: str, owner: str) -> None:
        """Release a lease held by ``owner``."""

    def leases(self, migration_id: str) -> List[Dict[str, Any]]:
        """Current leases of a migration."""

        return []

    def rewrite_history(
        self,
        migration_id: str,
        transform: Callable[[str, Dict[str, Any]], Optional[Dict[str, Any]]],
        apply: bool = False,
    ) -> Dict[str, int]:
        """Rewrite saved rows of the migration in place, earlier revisions included,
        outside source data: ``transform(collection, record)`` returns the new record
        or None to keep it. Returns ``{collection: rows}`` that change (or would,
        with ``apply=False``). Used only by explicit admin requests."""

        raise NotImplementedError(f"The {self.description} cannot rewrite its rows.")

    def latest_record(
        self, migration_id: str, collection: str, record_id: str
    ) -> Optional[Dict[str, Any]]:
        """The latest saved revision of one record, read from the store."""

        state = self.load(migration_id)
        return state.get(collection, record_id) if state else None

    def list_migrations(self) -> List[Dict[str, Any]]:
        """Return the ``migration`` header record of every saved migration."""

        raise NotImplementedError

    def load(self, migration_id: str) -> Optional[MigrationState]:
        """Load a migration, or None when it does not exist.

        Raises
        ------
        StateCompatibilityError
            When the saved state cannot be opened by this version.
        """

        raise NotImplementedError

    def save(self, state: MigrationState) -> None:
        """Persist the records changed since the last save."""

        raise NotImplementedError

    def write_read_model(
        self,
        name: str,
        migration_id: str,
        rows: List[Dict[str, Any]],
        schema: Dict[str, str],
    ) -> str:
        """Replace this migration's rows of a derived read model; returns where.

        Read models are flattened copies for querying (SQL, Spark, pandas). They
        are never read back as migration state.
        """

        raise NotImplementedError(f"The {self.description} has no read models.")

    def load_collections(
        self, migration_id: str, names: List[str]
    ) -> Dict[str, List[Dict[str, Any]]]:
        """The latest saved records of only some collections (cheap re-reads of
        small collections, such as suggestions and comments, written by others)."""

        state = self.load(migration_id)
        return {n: state.records(n) for n in names} if state else {}

    def load_plan_operations(
        self,
        migration_id: str,
        plan_ids: List[str],
        op_ids: Optional[List[str]] = None,
    ) -> List[Dict[str, Any]]:
        """The saved ``plan_operations`` rows of some plan revisions, optionally of
        some operations only (plan operations are read in pieces, never with
        :meth:`load`)."""

        raise NotImplementedError(
            f"The {self.description} cannot read plan operations."
        )

    @contextlib.contextmanager
    def hold_maintenance(self):
        """Defer background maintenance of the store while the tool works."""

        yield

    def review_versions(self, migration_id: str) -> Any:
        """A cheap token that changes when proposals or comments are saved by any
        session (no records are read), or None when the store cannot tell cheaply."""

        return None

    def execution_versions(self, migration_id: str) -> Any:
        """A cheap token that changes when any session records a run's outcome (the
        tasks), or None when the store cannot tell cheaply."""

        return None

    def load_plan_operation_index(
        self, migration_id: str, plan_ids: List[str]
    ) -> List[Dict[str, Any]]:
        """``plan_id``, ``op_id``, ``position`` and ``op_hash`` of the saved
        ``plan_operations`` rows of some revisions, without the operations."""

        return [
            {k: r.get(k) for k in ("plan_id", "op_id", "position", "op_hash")}
            for r in self.load_plan_operations(migration_id, plan_ids)
        ]


def _safe_id(migration_id: str) -> str:
    if not migration_id or not all(c.isalnum() or c in "-_" for c in migration_id):
        raise ValueError(f"Unexpected migration ID {migration_id!r}.")
    return migration_id


class MemoryStateStore(StateStore):
    """Keeps migration documents in memory."""

    description = "in-memory state (not persisted)"

    def __init__(self):
        self.documents: Dict[str, Dict[str, Any]] = {}
        self.saves = 0
        self._leases: Dict[tuple, Dict[str, Any]] = {}
        self._lock = threading.Lock()
        # Tests set this to simulate unavailable storage (FR-37).
        self.fail_saves = False
        self.read_models: Dict[tuple, List[Dict[str, Any]]] = {}

    def write_read_model(self, name, migration_id, rows, schema):
        self.read_models[(_safe_id(migration_id), name)] = copy.deepcopy(rows)
        return f"memory:v_{name}"

    def load_collections(self, migration_id, names):
        document = self.documents.get(migration_id) or {}
        return {n: copy.deepcopy(document.get(n, [])) for n in names}

    def review_versions(self, migration_id):
        document = self.documents.get(migration_id) or {}
        return tuple(
            sorted(
                (r["record_id"], r.get("revision"))
                for name in REVIEW_TABLES
                for r in document.get(name) or []
            )
        )

    def execution_versions(self, migration_id):
        document = self.documents.get(migration_id) or {}
        return tuple(
            sorted(
                (r["task_id"], r.get("status"), len(r.get("outcomes") or []))
                for r in document.get("tasks") or []
            )
        )

    def load_plan_operations(self, migration_id, plan_ids, op_ids=None):
        document = self.documents.get(migration_id) or {}
        return copy.deepcopy(
            _select_rows(document.get("plan_operations") or [], plan_ids, op_ids)
        )

    def claim(self, migration_id, op_id, owner, actor, ttl_seconds=900):
        with self._lock:
            now = time.time()
            current = self._leases.get((migration_id, op_id))
            if (
                current is None
                or current["owner"] == owner
                or current["expires_at"] <= now
            ):
                current = _lease(migration_id, op_id, owner, actor, now, ttl_seconds)
                self._leases[(migration_id, op_id)] = current
            return dict(current)

    def release(self, migration_id, op_id, owner):
        with self._lock:
            current = self._leases.get((migration_id, op_id))
            if current is not None and current["owner"] == owner:
                del self._leases[(migration_id, op_id)]

    def leases(self, migration_id):
        with self._lock:
            return [dict(v) for (m, _), v in self._leases.items() if m == migration_id]

    def rewrite_history(self, migration_id, transform, apply=False):
        counts: Dict[str, int] = {}
        with self._lock:
            document = self.documents.get(migration_id) or {}
            superseded = document.get("superseded") or {}
            for name in COLLECTIONS:
                if name in SOURCE_COLLECTIONS:
                    continue
                for rows in (document.get(name) or [], superseded.get(name) or []):
                    for i, record in enumerate(rows):
                        new = transform(name, record)
                        if new is not None:
                            counts[name] = counts.get(name, 0) + 1
                            if apply:
                                rows[i] = new
        return counts

    def list_migrations(self) -> List[Dict[str, Any]]:
        return [
            copy.deepcopy(doc["migration"][0])
            for doc in self.documents.values()
            if doc.get("migration")
        ]

    def load(self, migration_id: str) -> Optional[MigrationState]:
        document = self.documents.get(migration_id)
        if document is None:
            return None
        return MigrationState(
            copy.deepcopy(
                {k: v for k, v in document.items() if k not in LAZY_COLLECTIONS}
            )
        )

    def save(self, state: MigrationState) -> None:
        if self.fail_saves:
            raise OSError("The migration state store is unavailable.")
        migration = state.migration
        if migration is None:
            raise ValueError(
                "Cannot save a migration state without a migration record."
            )
        with self._lock:
            stored = self.documents.get(migration["migration_id"])
            document = merge_documents(stored, state) if stored else state.to_document()
            self.documents[migration["migration_id"]] = copy.deepcopy(document)
        state.mark_saved()
        state.merge_from(document)
        self.saves += 1


def _select_rows(
    rows: List[Dict[str, Any]], plan_ids: List[str], op_ids: Optional[List[str]]
) -> List[Dict[str, Any]]:
    plans = set(plan_ids)
    ops = None if op_ids is None else set(op_ids)
    return [
        r
        for r in rows
        if r.get("plan_id") in plans and (ops is None or r.get("op_id") in ops)
    ]


class JsonFileStateStore(StateStore):
    """Stores one JSON document per migration in a local folder.

    The large collections (source objects, relationships, plans) are kept in
    sidecar files next to the document and rewritten only when they change, so
    recording one task does not rewrite a whole-account inventory.

    Leases are lock files created with ``O_CREAT | O_EXCL``, which the local
    file system makes atomic; an expired lease is taken over by atomically
    renaming it away first, so only one taker can succeed.
    """

    def _lease_path(self, migration_id: str, op_id: str) -> str:
        safe = "".join(c if c.isalnum() or c in "-_" else "_" for c in str(op_id))
        return os.path.join(self.folder, f"{migration_id}.leases", f"{safe}.json")

    def claim(self, migration_id, op_id, owner, actor, ttl_seconds=900):
        path = self._lease_path(migration_id, op_id)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        for _ in range(20):
            now = time.time()
            lease = _lease(migration_id, op_id, owner, actor, now, ttl_seconds)
            try:
                handle = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except (FileExistsError, PermissionError):
                try:
                    with open(path, encoding="utf-8") as existing:
                        current = json.load(existing)
                except (OSError, ValueError):
                    time.sleep(0.01)  # removed or being removed by a taker
                    continue
                if current.get("owner") == owner or current.get("expires_at", 0) > now:
                    return current
                # Take over an expired lease under a second exclusive lock, and only
                # if the file still holds the expired lease just read: a fresh lease
                # written meanwhile by another taker is never removed.
                with _file_lock(path + ".takeover"):
                    try:
                        with open(path, encoding="utf-8") as existing:
                            still = json.load(existing)
                    except (OSError, ValueError):
                        continue
                    if (still.get("owner"), still.get("acquired_at")) == (
                        current.get("owner"),
                        current.get("acquired_at"),
                    ):
                        os.remove(path)
                continue
            with os.fdopen(handle, "w", encoding="utf-8") as stream:
                json.dump(lease, stream)
            return lease
        raise LeaseUnavailableError(
            f"Could not establish a lease for operation {op_id}."
        )

    def release(self, migration_id, op_id, owner):
        path = self._lease_path(migration_id, op_id)
        try:
            with open(path, encoding="utf-8") as existing:
                current = json.load(existing)
        except (OSError, ValueError):
            return
        if current.get("owner") == owner:
            try:
                os.remove(path)
            except OSError:
                pass

    def leases(self, migration_id):
        folder = os.path.join(self.folder, f"{migration_id}.leases")
        result = []
        if os.path.isdir(folder):
            for name in sorted(os.listdir(folder)):
                if name.endswith(".json"):
                    try:
                        with open(os.path.join(folder, name), encoding="utf-8") as f:
                            result.append(json.load(f))
                    except (OSError, ValueError):
                        continue
        return result

    def rewrite_history(self, migration_id, transform, apply=False):
        path = self._path(_safe_id(migration_id))
        counts: Dict[str, int] = {}
        if not os.path.exists(path):
            return counts

        def rewrite(name, rows):
            changed = False
            for i, record in enumerate(rows):
                new = transform(name, record)
                if new is not None:
                    counts[name] = counts.get(name, 0) + 1
                    rows[i], changed = new, True
            return changed

        with _file_lock(path + ".lock"):
            document = self._read(path)
            changed = False
            for name in COLLECTIONS:
                if name in SOURCE_COLLECTIONS or name in LAZY_COLLECTIONS:
                    continue
                side = self._sidecar(path, name)
                if name in SIDECAR_COLLECTIONS and os.path.exists(side):
                    rows = self._read(side)
                    if rewrite(name, rows) and apply:
                        self._write(side, rows, None)
                else:
                    changed = rewrite(name, document.get(name) or []) or changed
                changed = (
                    rewrite(name, (document.get("superseded") or {}).get(name) or [])
                    or changed
                )
            if changed and apply:
                self._write(path, document, 1)
            folder = path[: -len(".json")] + ".plan_operations"
            if os.path.isdir(folder):
                for file in sorted(os.listdir(folder)):
                    plan_file = os.path.join(folder, file)
                    rows = self._read(plan_file)
                    if rewrite("plan_operations", rows) and apply:
                        self._write(plan_file, rows, None)
        return counts

    def __init__(self, folder: str):
        self.folder = folder
        self.description = f"local folder '{folder}'"
        # (mtime, size) of each sidecar as this store last read or wrote it.
        self._seen: Dict[str, Any] = {}

    def _path(self, migration_id: str) -> str:
        safe = "".join(c for c in str(migration_id) if c.isalnum() or c in "-_")
        return os.path.join(self.folder, f"{safe}.json")

    @staticmethod
    def _sidecar(path: str, name: str) -> str:
        return path[: -len(".json")] + f".{name}.json"

    def write_read_model(self, name, migration_id, rows, schema):
        os.makedirs(self.folder, exist_ok=True)
        path = self._sidecar(self._path(_safe_id(migration_id)), f"v_{name}")
        self._write(path, rows, None)
        return path

    def review_versions(self, migration_id):
        # Proposals and comments are kept in the main document.
        path = self._path(migration_id)
        return self._signature(path) if os.path.exists(path) else None

    def execution_versions(self, migration_id):
        # Tasks are kept in the main document too.
        return self.review_versions(migration_id)

    def _plan_file(self, migration_id: str, plan_id: str) -> str:
        """Each plan revision's rows are one file, written once with that revision."""

        safe = "".join(c if c.isalnum() or c in "-_" else "_" for c in str(plan_id))
        folder = self._path(migration_id)[: -len(".json")] + ".plan_operations"
        return os.path.join(folder, f"{safe}.json")

    def load_plan_operations(self, migration_id, plan_ids, op_ids=None):
        rows: List[Dict[str, Any]] = []
        for plan_id in plan_ids:
            path = self._plan_file(migration_id, plan_id)
            if os.path.exists(path):
                with open(path, encoding="utf-8") as handle:
                    rows.extend(_select_rows(json.load(handle), [plan_id], op_ids))
        return rows

    def _write_plan_operations(self, migration_id: str, state: MigrationState) -> None:
        dirty = state.dirty_ids("plan_operations")
        by_plan: Dict[str, List[Dict[str, Any]]] = {}
        for record_id in sorted(dirty):
            record = state.get("plan_operations", record_id)
            if record is not None:
                by_plan.setdefault(record["plan_id"], []).append(record)
        for plan_id, rows in by_plan.items():
            path = self._plan_file(migration_id, plan_id)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            if os.path.exists(path):
                with open(path, encoding="utf-8") as handle:
                    known = {r["record_id"]: r for r in json.load(handle)}
                known.update({r["record_id"]: r for r in rows})
                rows = list(known.values())
            self._write(path, rows, None)

    def load_collections(self, migration_id, names):
        path = self._path(migration_id)
        if not os.path.exists(path):
            return {}
        with open(path, encoding="utf-8") as handle:
            document = json.load(handle)
        result = {}
        for name in names:
            side = self._sidecar(path, name)
            if name in SIDECAR_COLLECTIONS and os.path.exists(side):
                with open(side, encoding="utf-8") as handle:
                    result[name] = json.load(handle)
            else:
                result[name] = document.get(name, [])
        return result

    @staticmethod
    def _signature(path: str):
        stat = os.stat(path)
        return (stat.st_mtime_ns, stat.st_size)

    def _read(self, path: str) -> Any:
        with open(path, encoding="utf-8") as handle:
            value = json.load(handle)
        self._seen[path] = self._signature(path)
        return value

    def _write(self, path: str, value: Any, indent: Optional[int]) -> None:
        temporary = path + ".tmp"
        with open(temporary, "w", encoding="utf-8") as handle:
            handle.write(
                json.dumps(value, ensure_ascii=False, indent=indent, default=str)
            )
        os.replace(temporary, path)
        self._seen[path] = self._signature(path)

    def list_migrations(self) -> List[Dict[str, Any]]:
        if not os.path.isdir(self.folder):
            return []
        result = []
        for name in sorted(os.listdir(self.folder)):
            # Sidecars (<id>.<collection>.json) and backups (<id>.v<n>.json) are skipped.
            if not name.endswith(".json") or "." in name[: -len(".json")]:
                continue
            with open(os.path.join(self.folder, name), encoding="utf-8") as handle:
                document = json.load(handle)
            if document.get("migration"):
                result.append(document["migration"][0])
        return result

    def load(self, migration_id: str) -> Optional[MigrationState]:
        path = self._path(migration_id)
        if not os.path.exists(path):
            return None
        try:
            document = self._read(path)
            for name in SIDECAR_COLLECTIONS:
                side = self._sidecar(path, name)
                if os.path.exists(side):
                    document[name] = self._read(side)
        except ValueError as exc:
            raise StateCompatibilityError(
                f"The saved state at '{path}' is not valid JSON; it may be corrupted. "
                "The file was left unchanged for recovery."
            ) from exc
        return MigrationState(document)

    def save(self, state: MigrationState) -> None:
        migration = state.migration
        if migration is None:
            raise ValueError(
                "Cannot save a migration state without a migration record."
            )
        os.makedirs(self.folder, exist_ok=True)
        path = self._path(migration["migration_id"])
        with _file_lock(path + ".lock"):
            stored = None
            if state.upgraded_from is not None and os.path.exists(path):
                # Keep the pre-upgrade document recoverable (AC-43.3).
                base = path[: -len(".json")] + f".v{state.upgraded_from}"
                if not os.path.exists(base + ".json"):
                    os.replace(path, base + ".json")
                    for name in SIDECAR_COLLECTIONS:
                        side = self._sidecar(path, name)
                        if os.path.exists(side):
                            os.replace(side, f"{base}.{name}.json")
            # After the backup (by this or another session) the current document is
            # merged as usual, so no other session's records are overwritten.
            if os.path.exists(path):
                stored = self._read(path)
            document = merge_documents(stored, state) if stored else state.to_document()
            # Plan operations are written per revision, before the plan records
            # that refer to them.
            self._write_plan_operations(migration["migration_id"], state)
            for name in LAZY_COLLECTIONS:
                document.pop(name, None)
            adopted = {
                k: v for k, v in document.items() if k not in SIDECAR_COLLECTIONS
            }
            for name in SIDECAR_COLLECTIONS:
                merged = document.pop(name, [])
                side = self._sidecar(path, name)
                inline = stored is not None and name in stored  # single-file layout
                exists = os.path.exists(side)
                if exists and not inline:
                    changed = self._signature(side) != self._seen.get(side)
                    if not state.dirty_ids(name) and not changed:
                        continue  # unchanged on disk and here: not rewritten
                    merged = merge_collection(self._read(side), state, name)
                elif not merged and not exists:
                    continue
                self._write(side, merged, None)
                adopted[name] = merged
            self._write(path, document, 1)
        state.mark_saved()
        state.merge_from(adopted)


# ---------------------------------------------------------------------------
# Lakehouse (Delta) store
# ---------------------------------------------------------------------------
TABLE_PREFIX = "purview_migration_"
_ROW_SCHEMA = {
    "migration_id": "string",
    "record_id": "string",
    "revision": "long",
    "contract_version": "long",
    "saved_at": "string",
    "record_json": "string",
}


# Columns of plan_operations rows besides the common ones, so a revision's rows, or
# some operations of it, can be read without reading the whole table.
_PLAN_OPERATION_COLUMNS = {
    "plan_id": "string",
    "op_id": "string",
    "position": "long",
    "op_hash": "string",
    "kind": "string",
    "status": "string",
    "included": "boolean",
    "fingerprint": "string",
}
# Columns that identify a row without its (large) record.
_INDEX_COLUMNS = ["record_id", "revision", "saved_at", "contract_version"]


def _row_schema(collection: str) -> Dict[str, str]:
    if collection != "plan_operations":
        return _ROW_SCHEMA
    schema = {k: v for k, v in _ROW_SCHEMA.items() if k != "record_json"}
    schema.update(_PLAN_OPERATION_COLUMNS)
    schema["record_json"] = "string"
    return schema


def _plan_operation_columns(record: Dict[str, Any]) -> Dict[str, Any]:
    op = record.get("operation") or {}
    return {
        "plan_id": record.get("plan_id"),
        "op_id": record.get("op_id"),
        "position": int(record.get("position") or 0),
        "op_hash": record.get("op_hash"),
        "kind": op.get("kind"),
        "status": op.get("status"),
        "included": bool(op.get("included")),
        "fingerprint": op.get("fingerprint"),
    }


def table_name(collection: str) -> str:
    return f"{TABLE_PREFIX}{collection}"


_CACHE_INIT = threading.Lock()
# Delta operations that change no rows: cached reads stay valid across them.
_BENIGN_OPERATIONS = ("OPTIMIZE", "SET TBLPROPERTIES")


def _checkpoint_version(snapshot: Any) -> Optional[int]:
    """The version of a JVM snapshot's last checkpoint (-1: none), or None if unknown."""

    segment = snapshot.logSegment()
    try:
        return int(segment.checkpointProvider().version())
    except Exception:
        option = segment.checkpointVersionOpt()  # Delta 2.x
        return int(option.get()) if option.isDefined() else -1


# Delta writes a checkpoint every N commits of a table synchronously, inside the
# commit that reaches it (seen in Fabric: 3.5-24 s; Spark's default N is 10). The
# state tables get small commits all the time, so this store writes their
# checkpoints in the background instead (about 4 s, while nobody waits), once a
# table is this many commits past its last one; that also keeps reads fast (5 s
# with 60 commits to replay, 1.7 s after a checkpoint).
CHECKPOINT_IN_BACKGROUND_AFTER = 25
# A table is maintained at most this often (also when its checkpoint keeps failing).
MAINTENANCE_MIN_SECONDS = 300
# Deferred maintenance starts only after the tool has been idle this long.
MAINTENANCE_IDLE_SECONDS = 30.0
# deltalake compaction rewrites only files smaller than this: the many tiny files of
# single commits, not the large files an inventory writes.
SMALL_FILE_BYTES = 8 * 1024 * 1024
# Spark rewrites every file it compacts, so only tables up to this size are compacted
# (in seconds); larger ones (an inventory's objects) are only checkpointed.
COMPACT_MAX_BYTES = 64 * 1024 * 1024
# Fabric's "fast optimize" skips bins of small files (seen: 40 single-row files left
# as they were); it is turned off for the tool's own compaction.
_FABRIC_FAST_OPTIMIZE = "spark.microsoft.delta.optimize.fast.enabled"
_SPARK_OPTIMIZE_LOCK = threading.Lock()
# Delta's own interval stays only as a safety net, far beyond that.
CHECKPOINT_INTERVAL = 1000
_TABLE_CONFIGURATION = {"delta.checkpointInterval": str(CHECKPOINT_INTERVAL)}


def _row_key(row: Dict[str, Any]) -> tuple:
    """Which of two rows of a record is the later one."""

    return (int(row["revision"]), str(row.get("saved_at") or ""))


_LEASE_SCHEMA = (
    "migration_id STRING, op_id STRING, owner STRING, actor STRING, "
    "acquired_at DOUBLE, expires_at DOUBLE"
)

# Reserve room for the Spark request envelope, Arrow metadata and encoding.
_SPARK_BATCH_BYTES = 320 * 1024


def _spark_row_batches(rows: List[Dict[str, Any]]):
    batch = []
    size = 0
    for row in rows:
        row_size = len(json.dumps(row, ensure_ascii=False).encode("utf-8")) + 64
        if row_size > _SPARK_BATCH_BYTES:
            raise ValueError(
                "A single migration state record is too large to send to Fabric Spark."
            )
        if batch and size + row_size > _SPARK_BATCH_BYTES:
            yield batch
            batch, size = [], 0
        batch.append(row)
        size += row_size
    yield batch


def _lease_error(exc: BaseException) -> LeaseUnavailableError:
    return LeaseUnavailableError(
        "The migration state could not be locked for this operation.",
        technical=f"{type(exc).__name__}: {exception_text(exc)}",
    )


# Read in the background when a migration opens (merged on first use): the history,
# comments and review requests, and suggestions. In Fabric every table read is a Spark
# job and they queue: these held up opening by about 20 s.
DEFERRED_ON_OPEN = ("events", "comments", "proposals", "suggestions")
# The inventory tables: large, and changed only by a new inventory.
DISK_CACHED = ("source_objects", "relationships")
_DISK_CACHE_MAGIC = b"pv2fab-state-cache-3\n"
# Records per pickled chunk: the interpreter lock is released between chunks, so the
# tool stays responsive while a large table is written or read.
_DISK_CACHE_CHUNK = 20_000
# Above this many bytes in the folder nothing more is kept (each file is replaced, or
# gone with the session).
_DISK_CACHE_BUDGET = 1_500_000_000


def _disk_cache_folder() -> str:
    import tempfile

    getuid = getattr(os, "getuid", None)
    if getuid is not None:
        owner = str(getuid())
    else:
        import getpass
        import hashlib

        try:
            name = getpass.getuser()
        except Exception:
            name = os.environ.get("USERNAME") or "user"
        owner = hashlib.sha256(name.encode()).hexdigest()[:16]
    return os.path.join(tempfile.gettempdir(), f"sll-purview-to-fabric-{owner}")


def _private_folder(folder: str, create: bool) -> bool:
    """True when ``folder`` is a real directory only this user can use.

    Cached files are unpickled, so the cache is off unless the folder is not a
    symlink and, where POSIX ownership exists, is owned by this user with mode 0700.
    """

    import stat

    if create:
        try:
            os.makedirs(folder, mode=0o700, exist_ok=True)
        except OSError:
            return False
    try:
        info = os.lstat(folder)
    except OSError:
        return False
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        return False
    if getattr(info, "st_file_attributes", 0) & getattr(
        stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0
    ):
        return False  # a Windows junction
    getuid = getattr(os, "getuid", None)
    if getuid is not None:
        if info.st_uid != getuid() or stat.S_IMODE(info.st_mode) != 0o700:
            return False
    return True


def clear_disk_cache() -> None:
    """Forget every kept read (after the saved rows were rewritten)."""

    import shutil

    shutil.rmtree(_disk_cache_folder(), ignore_errors=True)


class _DiskCache:
    """Decoded records kept on the notebook's local disk, so the next kernel of the
    same session (a ``%pip install`` restarts it) neither reads nor decodes them again:
    an inventory table per Delta version, and the rows of each plan revision (never
    changed once written). Files are private to the user (0600 in a per-user 0700
    folder of the temp directory, checked before each use; otherwise nothing is kept)
    and gone with the session; any problem reading one reads the lakehouse instead."""

    def __init__(self, *scope: str) -> None:
        import hashlib

        self.folder = _disk_cache_folder()
        self.key = hashlib.sha256("|".join(scope).encode()).hexdigest()[:32]

    def _file(self, tag: Any) -> str:
        return os.path.join(self.folder, f"{self.key}.{tag}.pickle")

    def get(self, tag: Any, explain: bool = False) -> Any:
        """The value kept for ``tag`` (None when there is none); with ``explain``,
        ``(value, why it is missing)``."""

        import pickle

        def answer(value, why=None):
            return (value, why) if explain else value

        if tag is None:
            return answer(None, "no_version")
        if os.path.lexists(self.folder) and not _private_folder(self.folder, False):
            return answer(None, "untrusted_folder")
        name = self._file(tag)
        try:
            with open(name, "rb") as handle:
                if handle.read(len(_DISK_CACHE_MAGIC)) != _DISK_CACHE_MAGIC:
                    return answer(None, "other_format")
                header = pickle.load(handle)
                if not isinstance(header, tuple) or header[0] != f"{self.key}|{tag}":
                    return answer(None, "other_key")
                if header[1] == "chunks":
                    records: List[Any] = []
                    for _ in range(header[3]):
                        records.extend(pickle.load(handle))
                    return answer((header[2], records))
                return answer(header[2])
        except FileNotFoundError:
            listed = os.listdir(self.folder) if os.path.isdir(self.folder) else []
            older = any(n.startswith(f"{self.key}.") for n in listed)
            return answer(None, "other_version" if older else "no_file")
        except Exception:
            try:
                os.remove(name)
            except OSError:
                pass
            return answer(None, "unreadable")

    def put_value_now(self, tag: Any, value: Any) -> None:
        """Keep a small ``value`` (in this thread)."""

        import pickle

        self._write(
            tag,
            lambda out: pickle.dump(
                (f"{self.key}|{tag}", "value", value),
                out,
                protocol=pickle.HIGHEST_PROTOCOL,
            ),
            False,
        )

    def put_now(self, tag: Any, value: tuple, replace: bool = False) -> None:
        """Keep ``(contract version, records)`` in chunks (large: in this thread)."""

        import pickle

        version, records = value

        def write(out):
            chunks = range(0, len(records), _DISK_CACHE_CHUNK)
            pickle.dump(
                (f"{self.key}|{tag}", "chunks", version, len(chunks)),
                out,
                protocol=pickle.HIGHEST_PROTOCOL,
            )
            for start in chunks:
                end = start + _DISK_CACHE_CHUNK
                pickle.dump(
                    records[start:end],
                    out,
                    protocol=pickle.HIGHEST_PROTOCOL,
                )
                time.sleep(0)  # let the tool's thread run between chunks

        self._write(tag, write, replace)

    def _write(self, tag: Any, write: Callable[[Any], Any], replace: bool) -> None:
        try:
            if not _private_folder(self.folder, True):
                return

            def size(name: str) -> int:
                # Another table's file may be replaced meanwhile (written at once).
                try:
                    return os.path.getsize(os.path.join(self.folder, name))
                except OSError:
                    return 0

            if sum(size(n) for n in os.listdir(self.folder)) > _DISK_CACHE_BUDGET:
                return
            name = self._file(tag)
            temp = f"{name}.{os.getpid()}.{threading.get_ident()}.tmp"
            handle = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                with os.fdopen(handle, "wb") as out:
                    out.write(_DISK_CACHE_MAGIC)
                    write(out)
            except Exception:
                try:
                    os.remove(temp)
                except OSError:
                    pass
                return
            os.replace(temp, name)
            if replace:
                for other in os.listdir(self.folder):
                    if other.startswith(f"{self.key}.") and other != os.path.basename(
                        name
                    ):
                        try:
                            os.remove(os.path.join(self.folder, other))
                        except OSError:
                            pass
        except Exception:
            pass


class LakehouseStateStore(StateStore):
    """Stores migration state as append-only Delta tables in a lakehouse.

    Each collection of the contract is one table
    (``purview_migration_<collection>``) whose rows hold one revision of one
    record as JSON plus its identity columns. Access to the state is governed
    by the lakehouse's own permissions; sharing it shares no tokens.

    Parameters
    ----------
    lakehouse : str | uuid.UUID
        The lakehouse name or ID.
    workspace : str | uuid.UUID, default=None
        The workspace of the lakehouse.
    """

    def __init__(
        self,
        lakehouse: str | UUID,
        workspace: Optional[str | UUID] = None,
        onelake_token: Optional[Callable[[], str]] = None,
    ):
        from sempy_labs._helper_functions import (
            resolve_lakehouse_name_and_id,
            resolve_workspace_name_and_id,
        )

        self.workspace_name, self.workspace_id = resolve_workspace_name_and_id(
            workspace
        )
        self.lakehouse_name, self.lakehouse_id = resolve_lakehouse_name_and_id(
            lakehouse=lakehouse, workspace=self.workspace_id
        )
        self.description = (
            f"lakehouse '{self.lakehouse_name}' in workspace '{self.workspace_name}'"
        )
        self._schema: Optional[str] = None
        self._lease_table_ready = False
        # Outside Fabric the tables are read and written through OneLake with
        # deltalake and this storage token (``https://storage.azure.com``).
        self.onelake_token = onelake_token

    # The inventory tables' decoded records are kept on local disk per version (see
    # _DiskCache); False reads them from the lakehouse every time.
    disk_cache = True
    # Collections not needed to open a migration are read in the background (see
    # DEFERRED_ON_OPEN); False reads every collection before opening.
    defer_on_open = True

    # Reads are cached per table version: a table no session wrote since this store
    # last read it is not read again (each Spark read costs about a second).
    def _cache(self) -> Dict[Any, Any]:
        if getattr(self, "_row_cache", None) is None:
            with _CACHE_INIT:
                if getattr(self, "_row_cache", None) is None:
                    self._known_tables = set()
                    self._benign_versions = {}
                    self._cache_lock = threading.Lock()
                    self._row_cache = {}
        return self._row_cache

    def _version(self, path: str) -> Optional[int]:
        """The table's current Delta version; -1 when the table does not exist, None
        when it cannot be told cheaply (then reads are not cached)."""

        from sempy_labs._helper_functions import _pure_python_notebook

        if not self._direct and not self._exists(path):
            # A fresh lakehouse has no migration table. Don't start Spark or open
            # Delta just to check the version, and let existence-check errors surface.
            return -1
        try:
            if self._direct or _pure_python_notebook():
                try:
                    with self._opened_delta(path) as table:
                        return table.version()
                except Exception as exc:
                    if type(exc).__name__ == "TableNotFoundError":
                        return -1
                    raise
            return self._spark_version(path)
        except Exception:
            return None

    @contextlib.contextmanager
    def _opened_delta(self, path: str):
        """The table at ``path``, opened once per store with deltalake and brought up to
        date (only the new log entries are read) on each later use. Opening reads the
        whole log, which over the internet takes seconds per table (seen on a
        workstation: 36 opens, 96 s of a 3-minute connect)."""

        from deltalake import DeltaTable

        self._cache()
        with self._cache_lock:
            opened = self.__dict__.setdefault("_delta_tables", {})
            entry = opened.setdefault(path, [threading.Lock(), None])
        with entry[0]:
            if entry[1] is None:
                entry[1] = DeltaTable(path, storage_options=self._storage_options())
            else:
                try:
                    entry[1].update_incremental()
                except Exception:
                    entry[1] = DeltaTable(path, storage_options=self._storage_options())
            yield entry[1]

    def _spark_version(self, path: str) -> Optional[int]:
        from sempy_labs._helper_functions import _create_spark_session

        spark = _create_spark_session()
        mode = getattr(self, "_version_mode", None)
        if mode != "list":
            try:
                version = int(self._jvm_snapshot(spark, path).version())
                self._version_mode = "deltalog"
                return max(version, -1)
            except Exception:
                self._version_mode = "list"
        import notebookutils

        names = [f.name for f in notebookutils.fs.ls(path.rstrip("/") + "/_delta_log")]
        versions = [
            int(n[: -len(".json")])
            for n in names
            if n.endswith(".json") and n[: -len(".json")].isdigit()
        ]
        return max(versions) if versions else None

    def _note_append(
        self,
        collection: str,
        path: str,
        rows: List[Dict[str, Any]],
        version: Optional[int] = None,
    ):
        """Keep cached reads of a table this store appended to current: when the append
        is the only commit since the cached read, the rows are added to the cache."""

        cache = self._cache()
        with self._cache_lock:
            self._known_tables.add(path)
            entries = [k for k in cache if k[1] == collection]
        if not entries:
            return
        if version is None:
            version = self._version(path)
        with self._cache_lock:
            for key in entries:
                cached = cache.get(key)
                if cached is None:
                    continue
                benign = self._benign_versions.get(path, set())
                if (
                    version is None
                    or version <= cached[0]
                    or any(v not in benign for v in range(cached[0] + 1, version))
                ):
                    cache.pop(key, None)
                    continue
                mine = [r for r in rows if key[2] in (None, r.get("migration_id"))]
                if key[0] == "rows":
                    cache[key] = (version, cached[1] + mine)
                else:  # "latest": {record_id: index row} and the full rows read
                    latest, full, contract_version = cached[1]
                    latest, full = dict(latest), dict(full)
                    for row in mine:
                        current = latest.get(row["record_id"])
                        if current is None or _row_key(row) > _row_key(current):
                            latest[row["record_id"]] = row
                            full[row["record_id"]] = row
                    cache[key] = (
                        version,
                        (
                            latest,
                            full,
                            max(
                                [contract_version]
                                + [int(r["contract_version"]) for r in mine]
                            ),
                        ),
                    )

    @property
    def _direct(self) -> bool:
        return getattr(self, "onelake_token", None) is not None

    def _storage_options(self) -> Optional[Dict[str, str]]:
        if not self._direct:
            return None
        return {"bearer_token": self.onelake_token(), "use_fabric_endpoint": "true"}

    def _delta_writer(self):
        try:
            from deltalake import write_deltalake
        except ImportError as exc:
            raise ImportError(
                "Using the migration state outside a Fabric notebook needs the "
                "'deltalake' package: pip install \"semantic-link-labs[purview-to-fabric]\""
            ) from exc
        return write_deltalake

    def _exists(self, path: str) -> bool:
        self._cache()
        if path in self._known_tables:
            return True  # tables of the state are never removed by the tool
        found = self._exists_uncached(path)
        if found:
            self._known_tables.add(path)
        return found

    def _exists_uncached(self, path: str) -> bool:
        if self._direct:
            self._delta_writer()
            try:
                with self._opened_delta(path):
                    return True
            except Exception as exc:
                if (
                    type(exc).__name__ == "TableNotFoundError"
                    or "not found" in str(exc).lower()
                    or "no files in log segment" in str(exc).lower()
                ):
                    return False
                raise
        import notebookutils

        return notebookutils.fs.exists(path)

    def _path(self, collection: str) -> str:
        return self._table_path(table_name(collection))

    def _table_path(self, table: str) -> str:
        from sempy_labs._helper_functions import (
            _get_fabric_context_setting,
            create_abfss_path,
        )
        from sempy_labs.lakehouse._schemas import is_schema_enabled

        if self._schema is None:
            # save_as_delta_table writes to 'dbo' in schema-enabled lakehouses.
            self._schema = (
                "dbo"
                if is_schema_enabled(
                    lakehouse=self.lakehouse_id, workspace=self.workspace_id
                )
                else ""
            )
        if not hasattr(self, "_onelake_endpoint"):
            try:
                self._onelake_endpoint = _get_fabric_context_setting(
                    "trident.onelake.endpoint"
                )
            except (ImportError, RuntimeError):
                self._onelake_endpoint = None
        endpoint = self._onelake_endpoint
        if not endpoint and self._direct:
            endpoint = self._onelake_endpoint = _environment_onelake_endpoint()
        if endpoint:
            host = endpoint.removeprefix("https://").rstrip("/")
            schema = f"{self._schema}/" if self._schema else ""
            return (
                f"abfss://{self.workspace_id}@{host}/"
                f"{self.lakehouse_id}/Tables/{schema}{table}"
            )
        return create_abfss_path(
            lakehouse_id=self.lakehouse_id,
            lakehouse_workspace_id=self.workspace_id,
            delta_table_name=table,
            schema=self._schema or None,
        )

    def prepare_tables(self, progress: Callable[[int, int], None]) -> None:
        """Create missing state tables before the first migration is saved.

        Each new table is its own Delta commit (seconds each in Fabric), so they are
        created in parallel. ``progress`` is only called on the calling thread: Fabric
        drops widget updates made from worker threads."""
        from sempy_labs._helper_functions import _pure_python_notebook
        from sempy_labs.migration._purview_to_fabric import _timings as timings

        with_leases = not (self._direct or _pure_python_notebook())
        total = len(COLLECTIONS) + int(with_leases)
        progress(0, total)
        # Resolved once here (a REST call for the lakehouse schema) rather than racing
        # in the workers.
        self._path(COLLECTIONS[0])
        rec = timings.current()

        def create(collection: Optional[str]) -> None:
            started = time.perf_counter()
            if collection is None:
                self._spark()
            elif not self._exists(self._path(collection)):
                self._append(collection, [])
            if rec is not None:
                rec.detail(
                    f"state.create_table:{collection or 'leases'}",
                    time.perf_counter() - started,
                )

        tasks: List[Optional[str]] = list(COLLECTIONS) + ([None] if with_leases else [])
        failed: Optional[BaseException] = None
        with timings.phase("state.prepare_tables"):
            with concurrent.futures.ThreadPoolExecutor(
                min(8, len(tasks)), thread_name_prefix="pv2fab-setup"
            ) as pool:
                futures = [pool.submit(create, task) for task in tasks]
                for done, future in enumerate(
                    concurrent.futures.as_completed(futures), start=1
                ):
                    error = future.exception()
                    if error is not None and failed is None:
                        failed = error
                    progress(done, total)
        if failed is not None:
            raise failed

    def _read_table(
        self,
        collection: str,
        filters: List[tuple],
        columns: Optional[List[str]] = None,
    ) -> List[Dict[str, Any]]:
        """Rows of a collection's table matching ``filters`` (``(column, op, value)``
        with op ``=`` or ``in``), reading only ``columns`` when given."""

        from sempy_labs._helper_functions import _pure_python_notebook

        path = self._path(collection)
        if not self._exists(path):
            return []
        if self._direct or _pure_python_notebook():
            self._delta_writer()
            with self._opened_delta(path) as table:
                frame = _read_delta(path, None, filters, columns, table=table)
            return _frame_rows(frame)
        from pyspark.sql.functions import col
        from sempy_labs._helper_functions import _create_spark_session

        frame = _create_spark_session().read.format("delta").load(path)
        for column, op, value in filters:
            frame = frame.filter(
                col(column).isin(list(value)) if op == "in" else col(column) == value
            )
        if columns:
            frame = frame.select(*columns)
        return _frame_rows(_spark_to_pandas(frame))

    def _read_latest_records(self, collection: str, migration_id: str) -> tuple:
        """``(records, contract version)`` reading the record JSON of each record's
        latest row only (version 1 plan rows hold whole plans, superseded on upgrade).
        """

        cache = self._cache()
        key = ("latest", collection, migration_id)
        path = self._path(collection)
        table_version = self._version(path)
        if table_version == -1:
            cache[key] = (-1, ({}, {}, 0))
            return [], 0
        cached = cache.get(key)
        if table_version is not None and cached and cached[0] == table_version:
            latest, full, version = cached[1]
            return self._latest(list(full.values())), version
        scope = [("migration_id", "=", migration_id)]
        index = self._read_table(collection, scope, _INDEX_COLUMNS)
        if not index:
            if table_version is not None:
                cache[key] = (table_version, ({}, {}, 0))
            return [], 0
        version = max(int(r["contract_version"]) for r in index)
        latest: Dict[str, Dict[str, Any]] = {}
        for row in index:
            current = latest.get(row["record_id"])
            if current is None or _row_key(row) > _row_key(current):
                latest[row["record_id"]] = row
        rows = self._read_table(
            collection,
            scope
            + [
                ("record_id", "in", sorted(latest)),
                (
                    "saved_at",
                    "in",
                    sorted({str(r["saved_at"]) for r in latest.values()}),
                ),
            ],
        )
        wanted = {(k, str(r["saved_at"])) for k, r in latest.items()}
        full = {
            r["record_id"]: r
            for r in rows
            if (r["record_id"], str(r["saved_at"])) in wanted
        }
        if table_version is not None:
            cache[key] = (table_version, (latest, full, version))
        return self._latest(list(full.values())), version

    def review_versions(self, migration_id):
        """The Delta versions of the proposals and comments tables (one log listing
        each; no rows are read)."""

        versions = tuple(self._version(self._path(n)) for n in REVIEW_TABLES)
        return None if None in versions else versions

    def execution_versions(self, migration_id):
        """The Delta version of the tasks table (one log listing; no rows read)."""

        return self._version(self._path("tasks"))

    def _kept_plan_rows(self, migration_id: str, plan_ids) -> tuple:
        """``({plan_id: records}, missing plan IDs)`` from the disk cache."""

        kept: Dict[str, List[Dict[str, Any]]] = {}
        missing = []
        for plan_id in plan_ids:
            found = (
                _DiskCache(self._path("plan_operations"), migration_id, plan_id).get(
                    "rows"
                )
                if self.disk_cache
                else None
            )
            if isinstance(found, list):
                kept[plan_id] = found
            else:
                missing.append(plan_id)
        return kept, missing

    def _keep_plan_rows(self, migration_id: str, records) -> None:
        """Keep the complete rows of plan revisions (never changed once written), on
        disk once the tool has been idle."""

        if not self.disk_cache:
            return
        grouped: Dict[str, List[Dict[str, Any]]] = {}
        for record in records:
            grouped.setdefault(record["plan_id"], []).append(record)
        path = self._path("plan_operations")

        def keep() -> None:
            for plan_id, rows in grouped.items():
                _DiskCache(path, migration_id, plan_id).put_value_now("rows", rows)

        self._when_idle(keep)

    def load_plan_operation_index(self, migration_id, plan_ids):
        if not plan_ids:
            return []
        kept, missing = self._kept_plan_rows(migration_id, plan_ids)
        if not missing:
            # The index of rows kept whole: no read at all.
            return [
                {
                    "record_id": r["record_id"],
                    "revision": int(r.get("revision", 1)),
                    "saved_at": "",
                    **{
                        k: v
                        for k, v in _plan_operation_columns(r).items()
                        if k in ("plan_id", "op_id", "position", "op_hash")
                    },
                }
                for rows in kept.values()
                for r in rows
            ]
        rows = self._read_table(
            "plan_operations",
            [("migration_id", "=", migration_id), ("plan_id", "in", list(plan_ids))],
            [
                "record_id",
                "revision",
                "saved_at",
                "plan_id",
                "op_id",
                "position",
                "op_hash",
            ],
        )
        latest: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            current = latest.get(row["record_id"])
            if current is None or _row_key(row) > _row_key(current):
                latest[row["record_id"]] = row
        return list(latest.values())

    def load_plan_operations(self, migration_id, plan_ids, op_ids=None):
        if not plan_ids:
            return []
        kept, missing = self._kept_plan_rows(migration_id, plan_ids)
        wanted = None if op_ids is None else set(op_ids)
        records = [
            r
            for rows in kept.values()
            for r in rows
            if wanted is None or r.get("op_id") in wanted
        ]
        if not missing:
            return records
        filters = [
            ("migration_id", "=", migration_id),
            ("plan_id", "in", list(missing)),
        ]
        if op_ids is not None:
            filters.append(("op_id", "in", list(op_ids)))
        read = self._latest(self._read_table("plan_operations", filters))
        if op_ids is None:
            self._keep_plan_rows(migration_id, read)
        return records + read

    def _read_rows(
        self,
        collection: str,
        migration_id: Optional[str],
        version: Any = "unknown",
        keep: bool = True,
    ) -> List[Dict[str, Any]]:
        """Rows of a collection (cached per table version). ``version`` is the table's
        version when already known; ``keep=False`` does not keep the rows in memory
        (the inventory's raw rows, kept decoded on disk instead)."""

        cache = self._cache()
        key = ("rows", collection, migration_id)
        path = self._path(collection)
        # Taken before reading: the rows read are at least as new as this version.
        if version == "unknown":
            version = self._version(path)
        if version == -1:
            cache[key] = (-1, [])  # created by a later append: version 0
            return []
        cached = cache.get(key)
        if version is not None and cached and cached[0] == version:
            return list(cached[1])
        every = cache.get(("rows", collection, None)) if migration_id else None
        if version is not None and every and every[0] == version:
            # Read already for every migration (finding the migration to open).
            rows = [r for r in every[1] if r.get("migration_id") == migration_id]
            cache[key] = (version, list(rows))
            return rows
        rows = self._read_rows_uncached(path, migration_id)
        if version is not None and keep:
            # Read after the version was taken: at least as new as the version says.
            cache[key] = (version, list(rows))
        return rows

    def _read_rows_uncached(
        self, path: str, migration_id: Optional[str]
    ) -> List[Dict[str, Any]]:
        from sempy_labs._helper_functions import _pure_python_notebook

        if not self._exists(path):
            return []
        if self._direct or _pure_python_notebook():
            self._delta_writer()
            with self._opened_delta(path) as table:
                frame = _read_delta(
                    path,
                    None,
                    (
                        [("migration_id", "=", migration_id)]
                        if migration_id is not None
                        else []
                    ),
                    table=table,
                )
            return _frame_rows(frame)
        from sempy_labs._helper_functions import _read_delta_table

        frame = _read_delta_table(path)
        if hasattr(frame, "toPandas"):
            if migration_id is not None:
                frame = frame.filter(frame["migration_id"] == migration_id)
            frame = _spark_to_pandas(frame)
        elif migration_id is not None:
            frame = frame[frame["migration_id"] == migration_id]
        return _frame_rows(frame)

    @staticmethod
    def _latest(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        latest: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            current = latest.get(row["record_id"])
            if current is None or (
                int(row["revision"]),
                str(row.get("saved_at") or ""),
            ) > (
                int(current["revision"]),
                str(current.get("saved_at") or ""),
            ):
                latest[row["record_id"]] = row
        return _decode_records(list(latest.values()))

    def list_migrations(self) -> List[Dict[str, Any]]:
        return self._latest(self._read_rows("migration", None))

    def _records(self, collection: str, migration_id: str) -> List[Dict[str, Any]]:
        if collection == "plans":
            return self._read_latest_records(collection, migration_id)[0]
        return self._latest(self._read_rows(collection, migration_id))

    def load_collections(self, migration_id, names):
        names = list(names)
        if len(names) < 2:
            return {n: self._records(n, migration_id) for n in names}
        # Tables are read in parallel; each read waits mostly on storage.
        with concurrent.futures.ThreadPoolExecutor(min(8, len(names))) as pool:
            futures = {n: pool.submit(self._records, n, migration_id) for n in names}
            return {n: f.result() for n, f in futures.items()}

    def latest_record(self, migration_id, collection, record_id):
        rows = [
            r
            for r in self._read_rows(collection, migration_id)
            if r["record_id"] == record_id
        ]
        records = self._latest(rows)
        return records[0] if records else None

    # -- leases (Spark SQL MERGE) -------------------------------------------
    def _spark(self):
        from sempy_labs._helper_functions import _pure_python_notebook

        if self._direct:
            raise LeaseUnavailableError(
                "Execution runs in a Fabric notebook; outside Fabric the migration "
                "state can be read and planned, not executed."
            )
        if _pure_python_notebook():
            raise LeaseUnavailableError(
                "Coordinated execution needs a PySpark notebook: the lakehouse lease "
                "relies on Delta MERGE conflict detection. Inventory and planning still "
                "work in a pure Python notebook."
            )
        from delta.tables import DeltaTable
        from sempy_labs._helper_functions import _create_spark_session

        spark = _create_spark_session()
        if self._lease_table_ready:
            return spark
        path = self._path("leases")
        # Not SQL DDL: in a schema-enabled lakehouse "CREATE TABLE IF NOT EXISTS
        # delta.`<path>`" fails once the table exists (SCHEMA_NOT_FOUND; seen live).
        if not DeltaTable.isDeltaTable(spark, path):
            try:
                spark.createDataFrame([], _LEASE_SCHEMA).write.format("delta").mode(
                    "ignore"
                ).save(path)
            except Exception:
                # Another session may have created it at the same moment.
                if not DeltaTable.isDeltaTable(spark, path):
                    raise
        self._lease_table_ready = True
        return spark

    def claim(self, migration_id, op_id, owner, actor, ttl_seconds=900):
        """Claim through one Delta ``MERGE``.

        Two sessions that MERGE the same operation concurrently both read the
        matching rows; Delta's optimistic concurrency then fails one of the
        commits, so at most one claim of a free or expired lease wins. The
        holder is re-read afterwards and returned.
        """

        try:
            spark = self._spark()
        except LeaseUnavailableError:
            raise
        except Exception as exc:
            raise _lease_error(exc) from exc
        path = self._path("leases")
        now = time.time()
        lease = _lease(migration_id, op_id, owner, actor, now, ttl_seconds)
        # The Delta merge API on the table's path, not SQL: 'MERGE INTO delta.`path`'
        # goes through the catalog, and for a second person in a notebook whose
        # default lakehouse someone else attached the Hive metastore refuses it (seen
        # in Fabric: 'Unable to fetch mwc token'). Values reach Spark as data.
        try:
            from delta.tables import DeltaTable
            from pyspark.sql.functions import col

            source = spark.createDataFrame([lease], _LEASE_SCHEMA)
            (
                DeltaTable.forPath(spark, path)
                .alias("t")
                .merge(
                    source.alias("s"),
                    (col("t.migration_id") == col("s.migration_id"))
                    & (col("t.op_id") == col("s.op_id")),
                )
                .whenMatchedUpdateAll(
                    condition=(col("t.owner") == col("s.owner"))
                    | (col("t.expires_at") <= col("s.acquired_at"))
                )
                .whenNotMatchedInsertAll()
                .execute()
            )
        except Exception as exc:
            text = exception_text(exc)
            if "Concurrent" not in type(exc).__name__ and "Concurrent" not in text:
                raise _lease_error(exc) from exc
        try:
            from pyspark.sql.functions import col, lit

            rows = (
                spark.read.format("delta")
                .load(path)
                .filter(
                    (col("migration_id") == lit(migration_id))
                    & (col("op_id") == lit(op_id))
                )
                .collect()
            )
        except Exception as exc:
            raise _lease_error(exc) from exc
        if len(rows) != 1:
            raise LeaseUnavailableError(
                f"The lease of operation {op_id} is not unique."
            )
        return rows[0].asDict()

    def release(self, migration_id, op_id, owner):
        from delta.tables import DeltaTable
        from pyspark.sql.functions import col, lit

        try:
            spark = self._spark()
            table = DeltaTable.forPath(spark, self._path("leases"))
        except Exception:
            return  # the lease simply expires after its time-to-live
        condition = (
            (col("migration_id") == lit(migration_id))
            & (col("op_id") == lit(op_id))
            & (col("owner") == lit(owner))
        )
        for _ in range(3):
            try:
                table.update(condition=condition, set={"expires_at": lit(0.0)})
                return
            except Exception as exc:
                text = exception_text(exc)
                if "Concurrent" not in type(exc).__name__ and "Concurrent" not in text:
                    return  # the lease simply expires after its time-to-live
                time.sleep(0.2)

    def leases(self, migration_id):
        return [
            {
                k: r[k]
                for k in r
                if k in ("op_id", "owner", "actor", "acquired_at", "expires_at")
            }
            for r in self._read_rows("leases", migration_id)
        ]

    def load(self, migration_id: str) -> Optional[MigrationState]:
        document: Dict[str, Any] = {"contract": CONTRACT_NAME}

        from sempy_labs.migration._purview_to_fabric import _timings as timings

        recording = timings.current()

        def detail(name: str, seconds: float = 0.0) -> None:
            if recording is not None:
                recording.detail(name, seconds)

        def read(collection: str) -> tuple:
            started = time.monotonic()
            try:
                return read_now(collection)
            finally:
                detail(f"store.read.{collection}", time.monotonic() - started)

        def read_now(collection: str) -> tuple:
            if collection == "plans":
                return self._read_latest_records(collection, migration_id)[::-1]
            if collection not in DISK_CACHED:
                rows = self._read_rows(collection, migration_id)
                found = max([0] + [int(r["contract_version"]) for r in rows])
                return found, self._latest(rows)
            version = self._version(self._path(collection))
            kept = None
            if not self.disk_cache:
                detail(f"cache.miss:{collection}:disabled")
            elif version is None or version < 0:
                detail(f"cache.miss:{collection}:version_unknown")
            else:
                kept = _DiskCache(self._path(collection), migration_id)
                started = time.monotonic()
                hit, why = kept.get(version, explain=True)
                if hit is not None:
                    detail(f"cache.hit:{collection}", time.monotonic() - started)
                    return hit
                detail(f"cache.miss:{collection}:{why}", time.monotonic() - started)
            rows = self._read_rows(
                collection, migration_id, version=version, keep=kept is None
            )
            found = max([0] + [int(r["contract_version"]) for r in rows])
            result = (found, self._latest(rows))
            if kept is not None:
                # Written once the tool has been idle (it takes seconds of the CPU an
                # action needs); nothing changes inventory records in place.
                self._when_idle(lambda: kept.put_now(version, result, replace=True))
            return result

        # Every table is read at once: each read waits mostly on storage (in Fabric a
        # Spark job each; read one after another, opening took 41 s). The largest
        # (the inventory) first.
        later = [c for c in DEFERRED_ON_OPEN if self.defer_on_open]
        names = sorted(
            (c for c in COLLECTIONS if c not in LAZY_COLLECTIONS and c not in later),
            key=lambda c: (c not in SOURCE_COLLECTIONS, c),
        )
        from sempy_labs.migration._purview_to_fabric._timings import paused_gc

        # Decoding allocates millions of objects: the cyclic collector would scan them
        # again and again (it doubled the decoding time).
        with (
            paused_gc(),
            concurrent.futures.ThreadPoolExecutor(
                min(8, len(names)), thread_name_prefix="pv2fab-load"
            ) as pool,
        ):
            futures = {c: pool.submit(read, c) for c in names}
            results = {c: f.result() for c, f in futures.items()}
        version = 0
        for collection in COLLECTIONS:
            if collection in LAZY_COLLECTIONS or collection in later:
                # read in pieces (load_plan_operations), or in the background
                document[collection] = []
                continue
            found, records = results[collection]
            version = max(version, found)
            document[collection] = records
        if not document["migration"]:
            return None
        document["contract_version"] = version or CONTRACT_VERSION
        check_document(document)
        state = MigrationState(document)
        if later and version in (0, CONTRACT_VERSION):
            # Read after what opening needs (they would queue for the same Spark
            # slots): history, comments, suggestions. Each is merged on first use.
            pool = self.__dict__.get("_later_pool")
            if pool is None:
                pool = self.__dict__["_later_pool"] = (
                    concurrent.futures.ThreadPoolExecutor(
                        len(DEFERRED_ON_OPEN), thread_name_prefix="pv2fab-later"
                    )
                )
            for collection in later:
                state.defer(
                    collection,
                    pool.submit(lambda c=collection: read(c)[1]),
                )
        elif later:
            # Saved by an earlier contract version: everything is read now.
            for collection in later:
                found, records = read(collection)
                for record in records:
                    state.collections[collection][record["record_id"]] = record
        return state

    def _append(self, collection: str, rows: List[Dict[str, Any]]) -> None:
        """Append rows to a collection's Delta table.

        Written straight to the table path resolved once per store: the general
        ``save_as_delta_table`` resolves the workspace and lakehouse again on every
        call (seen live: 4-17 s per small write, two thirds of an inventory's
        saving time).
        """

        import pandas as pd
        from sempy_labs._helper_functions import _pure_python_notebook

        columns = _row_schema(collection)
        path = self._path(collection)
        if self._direct or _pure_python_notebook():
            import pyarrow as pa

            frame = pd.DataFrame(rows, columns=list(columns))
            write_deltalake = self._delta_writer()
            types = {"long": pa.int64(), "boolean": pa.bool_()}
            schema = pa.schema(
                [(name, types.get(kind, pa.string())) for name, kind in columns.items()]
            )
            write_deltalake(
                path,
                pa.Table.from_pandas(frame, schema=schema, preserve_index=False),
                mode="append",
                storage_options=self._storage_options(),
                configuration=_TABLE_CONFIGURATION,  # applied when it creates the table
            )
            self._note_append(collection, path, rows)
            self._count_deltalake_commit(path)
            return
        from pyspark.sql.types import (
            BooleanType,
            LongType,
            StringType,
            StructField,
            StructType,
        )
        from sempy_labs._helper_functions import _create_spark_session

        types = {"long": LongType(), "boolean": BooleanType()}
        schema = StructType(
            [
                StructField(name, types.get(kind, StringType()), True)
                for name, kind in columns.items()
            ]
        )
        spark = _create_spark_session()
        _arrow_on(spark)
        for batch in list(_spark_row_batches(rows)):
            frame = pd.DataFrame(batch, columns=list(columns))
            writer = (
                spark.createDataFrame(frame, schema)
                .write.mode("append")
                .format("delta")
            )
            if self._prepare_spark_table(spark, path):
                writer = writer.option(
                    "delta.checkpointInterval", str(CHECKPOINT_INTERVAL)
                )
            writer.save(path)
            self._after_spark_append(spark, collection, path, batch)

    def _after_spark_append(self, spark: Any, collection: str, path: str, rows) -> None:
        version = checkpointed = None
        try:
            snapshot = self._jvm_snapshot(spark, path)
            version = int(snapshot.version())
            checkpointed = _checkpoint_version(snapshot)
        except Exception:
            pass
        self._note_append(collection, path, rows, version=version)
        if (
            version is not None
            and checkpointed is not None
            and version - checkpointed >= CHECKPOINT_IN_BACKGROUND_AFTER
        ):
            self._maintain_in_background(spark, path)

    def _count_deltalake_commit(self, path: str) -> None:
        """deltalake: maintain the table in the background every so many commits."""

        self._cache()
        with self._cache_lock:
            counts = getattr(self, "_commit_counts", None)
            if counts is None:
                counts = self._commit_counts = {}
            counts[path] = counts.get(path, 0) + 1
            due = counts[path] % CHECKPOINT_IN_BACKGROUND_AFTER == 0
        if due:
            self._maintain_in_background(None, path)

    def _benign(self, path: str, history: List[Dict[str, Any]], since: int) -> None:
        """Remember versions after ``since`` that changed no rows (compaction, table
        properties), so cached reads stay valid across them."""

        versions = {
            int(h["version"])
            for h in history
            if h.get("version") is not None
            and int(h["version"]) > since
            and h.get("operation") in _BENIGN_OPERATIONS
        }
        if versions:
            with self._cache_lock:
                self._benign_versions.setdefault(path, set()).update(versions)

    @contextlib.contextmanager
    def hold_maintenance(self):
        """Defer background table maintenance while the tool works (an inventory, a
        plan, any widget action): it competes with the work's own Delta writes for
        Spark (seen in Fabric: a 1 s write took up to 8.6 s during a compaction).
        What came due runs when the last hold ends."""

        self._cache()
        with self._cache_lock:
            self._holds = getattr(self, "_holds", 0) + 1
        try:
            yield
        finally:
            with self._cache_lock:
                self._holds -= 1
                self._held_until = time.monotonic()
                waiting = self._holds == 0 and bool(
                    getattr(self, "_deferred", None)
                    or getattr(self, "_idle_jobs", None)
                )
            if waiting:
                self._maintain_when_idle()

    def _when_idle(self, job: Callable[[], None]) -> None:
        """Run ``job`` in the background once the tool has been idle (as deferred
        maintenance); at once when the tool holds nothing (outside the widget)."""

        self._cache()
        with self._cache_lock:
            if getattr(self, "_holds", 0) > 0:
                self.__dict__.setdefault("_idle_jobs", []).append(job)
                return
        self._run_jobs([job])

    @staticmethod
    def _run_jobs(jobs: List[Callable[[], None]]) -> None:
        def run():
            for job in jobs:
                try:
                    job()
                except Exception:
                    pass

        threading.Thread(target=run, daemon=True, name="pv2fab-cache").start()

    def _maintain_when_idle(self) -> None:
        """Run the deferred maintenance once the tool has been idle for
        MAINTENANCE_IDLE_SECONDS: a person deciding clicks again within seconds, and a
        compaction running meanwhile slowed the next decision's writes (seen in Fabric:
        an event append took 7.5 s instead of 1 s)."""

        self._cache()
        with self._cache_lock:
            idle = time.monotonic() - getattr(self, "_held_until", 0.0)
            if getattr(self, "_holds", 0) > 0:
                return  # the hold that ends later starts it again
            if idle < MAINTENANCE_IDLE_SECONDS:
                if getattr(self, "_idle_timer", None) is None:
                    timer = threading.Timer(
                        MAINTENANCE_IDLE_SECONDS - idle, self._idle_timer_fired
                    )
                    timer.daemon = True
                    self._idle_timer = timer
                    timer.start()
                return
            due = list(getattr(self, "_deferred", {}).items())
            self._deferred = {}
            jobs, self._idle_jobs = getattr(self, "_idle_jobs", []), []
        if jobs:
            self._run_jobs(jobs)
        for path, spark in due:
            self._maintain_in_background(spark, path)

    def _idle_timer_fired(self) -> None:
        with self._cache_lock:
            self._idle_timer = None
        self._maintain_when_idle()

    def _maintain_in_background(self, spark: Any, path: str) -> None:
        """Compact the table's small files and write its checkpoint on one background
        worker (once at a time per table, at most every few minutes): each commit adds
        a file, and reads slow down as they pile up (seen in Fabric: 25 s for 141 files
        of a few rows). Only files under SMALL_FILE_BYTES are rewritten, so the large
        files of an inventory are left alone."""

        self._cache()
        with self._cache_lock:
            busy = getattr(self, "_checkpointing", None)
            if busy is None:
                busy = self._checkpointing = set()
                self._maintained_at = {}
                self._maintenance = self._maintenance_executor()
            if getattr(self, "_holds", 0) > 0:
                self._deferred = getattr(self, "_deferred", {})
                self._deferred[path] = spark
                return
            if path in busy or (
                time.monotonic() - self._maintained_at.get(path, -1e9)
                < MAINTENANCE_MIN_SECONDS
            ):
                return
            busy.add(path)
            self._maintained_at[path] = time.monotonic()

        def maintain():
            try:
                if spark is None:
                    from deltalake import DeltaTable

                    table = DeltaTable(path, storage_options=self._storage_options())
                    if _reader_features(table):
                        # Tables with deletion vectors (created by Fabric Spark) are
                        # left to Spark; deltalake does not rewrite them.
                        return
                    since = table.version()
                    table.optimize.compact(target_size=SMALL_FILE_BYTES)
                    table = DeltaTable(path, storage_options=self._storage_options())
                    self._benign(path, table.history(10), since)
                    table.create_checkpoint()
                else:
                    from delta.tables import DeltaTable

                    snapshot = self._jvm_snapshot(spark, path)
                    since = int(snapshot.version())
                    table = DeltaTable.forPath(spark, path)
                    if int(snapshot.sizeInBytes()) <= COMPACT_MAX_BYTES:
                        with _SPARK_OPTIMIZE_LOCK:
                            previous = spark.conf.get(_FABRIC_FAST_OPTIMIZE, None)
                            spark.conf.set(_FABRIC_FAST_OPTIMIZE, "false")
                            try:
                                table.optimize().executeCompaction()
                            finally:
                                if previous is None:
                                    spark.conf.unset(_FABRIC_FAST_OPTIMIZE)
                                else:
                                    spark.conf.set(_FABRIC_FAST_OPTIMIZE, previous)
                    history = [
                        r.asDict()
                        for r in table.history(10)
                        .select("version", "operation")
                        .collect()
                    ]
                    self._benign(path, history, since)
                    spark._jvm.org.apache.spark.sql.delta.DeltaLog.forTable(
                        spark._jsparkSession, path
                    ).checkpoint()
            except Exception as exc:
                self._maintenance_failed(path, exc)  # only speed is at stake
            finally:
                with self._cache_lock:
                    busy.discard(path)

        self._maintenance.submit(maintain)

    def _maintenance_executor(self) -> Any:
        """Where table maintenance runs: one background worker (tests run it inline)."""

        return concurrent.futures.ThreadPoolExecutor(
            1, thread_name_prefix="pv2fab-state-maintenance"
        )

    def _maintenance_failed(self, path: str, exc: BaseException) -> None:
        """A maintenance run failed; ignored, since only read speed is at stake."""

    def _prepare_spark_table(self, spark: Any, path: str) -> bool:
        """Once per table and store: True when the table does not exist yet (it is
        created with the checkpoint interval); an existing table with a shorter
        interval gets it set once. Problems only cost speed, so they are ignored."""

        self._cache()
        with self._cache_lock:
            tuned = getattr(self, "_tuned_tables", None)
            if tuned is None:
                tuned = self._tuned_tables = set()
            if path in tuned:
                return False
            tuned.add(path)
        try:
            snapshot = self._jvm_snapshot(spark, path)
            if int(snapshot.version()) < 0:
                return True
            current = (
                snapshot.metadata().configuration().get("delta.checkpointInterval")
            )
            if current.isDefined() and int(current.get()) >= CHECKPOINT_INTERVAL:
                return False
            # The path is the store's own table path (IDs and fixed names only).
            spark.sql(
                f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES "
                f"('delta.checkpointInterval' = '{CHECKPOINT_INTERVAL}')"
            )
            from delta.tables import DeltaTable

            history = DeltaTable.forPath(spark, path).history(3)
            self._benign(
                path,
                [r.asDict() for r in history.select("version", "operation").collect()],
                int(snapshot.version()),
            )
        except Exception:
            pass
        return False

    @staticmethod
    def _jvm_snapshot(spark: Any, path: str) -> Any:
        """The table's current snapshot from the JVM's Delta log (cached per table;
        it lists only the commits after the last checkpoint)."""

        jvm = spark._jvm
        log = jvm.org.apache.spark.sql.delta.DeltaLog.forTable(
            spark._jsparkSession, path
        )
        empty = jvm.scala.Option.empty()
        for args in ((False, empty, empty), (False, empty), (False,)):
            try:
                return log.update(*args)
            except Exception as exc:
                if "does not exist" not in str(exc):
                    raise
        raise RuntimeError("DeltaLog.update has an unknown signature.")

    def rewrite_history(self, migration_id, transform, apply=False):
        """Rewrites matching rows in place with a Delta MERGE on the row's identity
        and its old ``record_json`` (and, for plan operations, ``op_hash``). Earlier
        Delta versions keep the old rows until the table is vacuumed; this never
        vacuums."""

        if apply:
            clear_disk_cache()  # rows kept on disk would hold the old values
        counts: Dict[str, int] = {}
        for name in COLLECTIONS:
            if name in SOURCE_COLLECTIONS:
                continue
            path = self._path(name)
            changes = []
            for row in self._read_rows_uncached(path, migration_id):
                try:
                    record = json.loads(row["record_json"])
                except (TypeError, ValueError):
                    continue
                new = transform(name, record)
                if new is None:
                    continue
                change = {
                    "migration_id": row["migration_id"],
                    "record_id": row["record_id"],
                    "revision": int(row["revision"]),
                    "saved_at": str(row["saved_at"]),
                    "old_json": row["record_json"],
                    "record_json": json.dumps(new, ensure_ascii=False, default=str),
                }
                if name == "plan_operations":
                    change["op_hash"] = new.get("op_hash")
                changes.append(change)
            if changes:
                counts[name] = len(changes)
                if apply:
                    self._merge_rewrite(name, path, changes)
        return counts

    def _merge_rewrite(self, name: str, path: str, changes: List[Dict[str, Any]]):
        import pandas as pd
        from sempy_labs._helper_functions import _pure_python_notebook

        predicate = (
            "t.migration_id = s.migration_id AND t.record_id = s.record_id AND "
            "t.revision = s.revision AND t.saved_at = s.saved_at AND "
            "t.record_json = s.old_json"
        )
        updates = {"record_json": "s.record_json"}
        if name == "plan_operations":
            updates["op_hash"] = "s.op_hash"
        frame = pd.DataFrame(changes)
        if self._direct or _pure_python_notebook():
            import pyarrow as pa
            from deltalake import DeltaTable

            table = DeltaTable(path, storage_options=self._storage_options())
            if _reader_features(table):
                raise StateCompatibilityError(
                    f"The table of '{name}' uses Delta features this Python notebook "
                    "cannot rewrite (deletion vectors); run it in a PySpark notebook."
                )
            types = {"revision": pa.int64()}
            schema = pa.schema([(c, types.get(c, pa.string())) for c in frame.columns])
            (
                table.merge(
                    source=pa.Table.from_pandas(
                        frame, schema=schema, preserve_index=False
                    ),
                    predicate=predicate,
                    source_alias="s",
                    target_alias="t",
                )
                .when_matched_update(updates=updates)
                .execute()
            )
            return
        from delta.tables import DeltaTable
        from sempy_labs._helper_functions import _create_spark_session

        spark = _create_spark_session()
        (
            DeltaTable.forPath(spark, path)
            .alias("t")
            .merge(spark.createDataFrame(frame).alias("s"), predicate)
            .whenMatchedUpdate(set=updates)
            .execute()
        )

    def save(self, state: MigrationState) -> None:
        migration = state.migration
        if migration is None:
            raise ValueError(
                "Cannot save a migration state without a migration record."
            )
        saved_at = utc_now()
        pending = state.pending_records()

        def rows_of(collection):
            records = pending[collection]
            return [
                {
                    "migration_id": migration["migration_id"],
                    "record_id": record["record_id"],
                    "revision": int(record.get("revision", 1)),
                    "contract_version": int(
                        record.get("contract_version", CONTRACT_VERSION)
                    ),
                    "saved_at": saved_at,
                    **(
                        _plan_operation_columns(record)
                        if collection == "plan_operations"
                        else {}
                    ),
                    "record_json": json.dumps(record, ensure_ascii=False, default=str),
                }
                for record in records
            ]

        # One commit per table; independent tables are committed in parallel (unless
        # parallel_commits is off), and plan records only after the plan operations
        # they refer to.
        phases = [
            [c for c in pending if c != "plans"],
            [c for c in pending if c == "plans"],
        ]
        if not getattr(self, "parallel_commits", True):
            phases = [[c] for phase in phases for c in phase]
        with quiet_output():
            for phase in phases:
                if len(phase) == 1:
                    self._append(phase[0], rows_of(phase[0]))
                elif phase:
                    with concurrent.futures.ThreadPoolExecutor(len(phase)) as pool:
                        futures = [
                            pool.submit(lambda c: self._append(c, rows_of(c)), c)
                            for c in phase
                        ]
                        errors = [f.exception() for f in futures]
                    failed = next((e for e in errors if e is not None), None)
                    if failed is not None:
                        raise failed
        if pending.get("plan_operations"):
            # A revision's rows are written whole and never change: kept for the next
            # kernel, which then opens the plan without reading them.
            self._keep_plan_rows(migration["migration_id"], pending["plan_operations"])
        state.mark_saved()

    def write_read_model(self, name, migration_id, rows, schema):
        """Replace this migration's rows of ``purview_migration_v_<name>``."""

        from sempy_labs._helper_functions import _pure_python_notebook

        table = f"{TABLE_PREFIX}v_{name}"
        path = self._table_path(table)
        predicate = f"migration_id = '{_safe_id(migration_id)}'"
        exists = self._exists(path)
        values = [tuple(row.get(c) for c in schema) for row in rows]
        if self._direct or _pure_python_notebook():
            import pyarrow as pa

            types = {"long": pa.int64(), "boolean": pa.bool_()}
            arrow = pa.schema(
                [(c, types.get(k, pa.string())) for c, k in schema.items()]
            )
            data = pa.Table.from_pylist(
                [dict(zip(schema, v)) for v in values], schema=arrow
            )
            with quiet_output():
                self._delta_writer()(
                    path,
                    data,
                    mode="overwrite" if exists else "append",
                    predicate=predicate if exists else None,
                    storage_options=self._storage_options(),
                )
            return table
        from pyspark.sql.types import (
            BooleanType,
            LongType,
            StringType,
            StructField,
            StructType,
        )
        from sempy_labs._helper_functions import _create_spark_session

        types = {"long": LongType(), "boolean": BooleanType()}
        struct = StructType(
            [
                StructField(c, types.get(k, StringType()), True)
                for c, k in schema.items()
            ]
        )
        writer = (
            _create_spark_session()
            .createDataFrame(values, struct)
            .write.format("delta")
        )
        writer = (
            writer.mode("overwrite").option("replaceWhere", predicate)
            if exists
            else writer.mode("append")
        )
        with quiet_output():
            writer.save(path)
        return table
