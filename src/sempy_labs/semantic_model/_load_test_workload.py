"""Workload and identity parsing for the DAX load tester."""

import json
import os
import sys
from typing import Any, Callable, Iterable, NoReturn, Optional

ReadRemote = Callable[[str], str]
Visual = Optional[dict[str, str]]

_RESOURCES = "builtin"
_LAKEHOUSE_MOUNT = "/lakehouse/default"
_SOURCES_HELP = (
    "Files are loaded from:\n"
    "  'name.json'                          -> notebook Resources (builtin/name.json)\n"
    "  '/lakehouse/default/Files/name.json' -> the attached (default) lakehouse\n"
    "  'abfss://...'                        -> any OneLake path"
)
ANONYMOUS = {"effectiveUserName": "", "customData": "", "roles": ""}


def _https_to_abfss(url: str) -> str:
    from urllib.parse import urlparse

    parsed = urlparse(url)
    parts = parsed.path.lstrip("/").split("/", 2)
    if not parsed.netloc.endswith(".dfs.fabric.microsoft.com") or len(parts) < 3:
        return ""
    workspace, item, rest = parts
    return f"abfss://{workspace}@{parsed.netloc}/{item}/{rest}"


def _read_text(path: str, read_remote: Optional[ReadRemote]) -> str:
    if path.startswith(("https://", "http://")):
        hint = _https_to_abfss(path)
        raise ValueError(
            f"{path!r} uses the https:// form, which notebook file APIs cannot "
            "authenticate against. Use the abfss:// form instead."
            + (f" Try {hint!r}." if hint else "")
        )
    if path.startswith("abfss://"):
        if read_remote is None:
            raise RuntimeError(f"No OneLake reader is available for {path!r}.")
        return read_remote(path)
    with open(path, "r", encoding="utf-8-sig") as stream:
        return stream.read()


def _first_text(source: dict, *keys: str) -> Optional[str]:
    for key in keys:
        value = source.get(key)
        if isinstance(value, str) and value.strip():
            return value
    return None


def _warn_cached(cached: list[dict[str, str]]) -> None:
    titles = ", ".join(
        f"{v.get('visualTitle') or '(untitled)'} [{v.get('visualType') or '?'}]"
        for v in cached[:5]
    )
    extra = "" if len(cached) <= 5 else f" (+{len(cached) - 5} more)"
    print(
        f"{len(cached)} visual(s) had no 'Execute DAX Query' event and were "
        f"probably served from cache: {titles}{extra}. To capture their DAX, "
        "restart Power BI Desktop (or hard-reload the report in the service), "
        "start Performance Analyzer, select 'Refresh visuals' and export again.",
        file=sys.stderr,
    )


def normalize_queries_with_visuals(raw_json: str) -> tuple[list[str], list[Visual]]:
    """
    Parses a queries JSON document into ``(queries, visuals)``.

    Accepts a Power BI Performance Analyzer export (``{"events": [...]}``), an
    array of ``{"query": ...}`` objects or an array of DAX strings. ``visuals``
    is parallel to ``queries`` and holds ``visualId``/``visualTitle``/
    ``visualType`` for Performance Analyzer events, otherwise ``None``.
    """
    document = json.loads(raw_json.lstrip("\ufeff"))
    if isinstance(document, dict) and isinstance(document.get("events"), list):
        events = document["events"]
        queries: list[str] = []
        visuals: list[Visual] = []
        query_events = 0
        pending: Visual = None
        cached: list[dict[str, str]] = []
        for event in events:
            if not isinstance(event, dict):
                continue
            name = event.get("name")
            if name == "Visual Container Lifecycle":
                # A lifecycle without a following query was served from cache.
                if pending is not None:
                    cached.append(pending)
                metrics = event.get("metrics") or {}
                visual_id = (
                    _first_text(metrics, "visualId", "VisualId")
                    if isinstance(metrics, dict)
                    else None
                )
                pending = (
                    {
                        "visualId": visual_id,
                        "visualTitle": str(
                            metrics.get("visualTitle")
                            or metrics.get("VisualTitle")
                            or ""
                        ),
                        "visualType": str(
                            metrics.get("visualType") or metrics.get("VisualType") or ""
                        ),
                    }
                    if visual_id
                    else None
                )
                continue
            if name in ("Execute DAX Query", "Query"):
                query_events += 1
            metrics = event.get("metrics")
            query = (
                _first_text(metrics, "QueryText", "queryText")
                if isinstance(metrics, dict)
                else None
            ) or _first_text(event, "query", "QueryText", "queryText")
            if not query and isinstance(event.get("Query"), dict):
                query = _first_text(event["Query"], "Query")
            if query:
                queries.append(query)
                visuals.append(pending)
                pending = None
        if pending is not None:
            cached.append(pending)
        if cached:
            _warn_cached(cached)
        if not queries:
            raise ValueError(
                "The Performance Analyzer export contains no DAX query text "
                f"({len(events)} events, {query_events} query events). Re-record "
                "it with 'Refresh visuals' after starting the recording."
            )
        return queries, visuals
    if isinstance(document, list):
        queries = []
        for item in document:
            if isinstance(item, str):
                queries.append(item)
            elif isinstance(item, dict):
                value = item.get("query") or item.get("Query")
                if isinstance(value, str):
                    queries.append(value)
        if not queries:
            raise ValueError(
                f"The queries array ({len(document)} entries) contains no DAX. "
                "Expected DAX strings or objects with a 'query' field."
            )
        return queries, [None] * len(queries)
    raise ValueError(
        "Unrecognized queries file. Expected a JSON array or a Performance "
        "Analyzer export."
    )


def normalize_queries(raw_json: str) -> list[str]:
    """Parses a queries JSON document into a list of DAX strings."""
    return normalize_queries_with_visuals(raw_json)[0]


def normalize_queries_jsonl(raw_text: str) -> tuple[list[str], list[Visual]]:
    """
    Parses a Profiler/trace JSONL export into ``(queries, visuals)``.

    Each line is ``{"eventClass": "QueryEnd", "cols": {"TextData": ...}}``.
    Only ``QueryEnd`` events are used so related events don't duplicate a query.
    """
    queries: list[str] = []
    query_ends = bad_lines = 0
    for line in raw_text.lstrip("\ufeff").splitlines():
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            bad_lines += 1
            continue
        if not isinstance(event, dict):
            continue
        event_class = (
            event.get("eventClass")
            or event.get("EventClass")
            or event.get("event_class")
        )
        if (
            not isinstance(event_class, str)
            or event_class.strip().lower() != "queryend"
        ):
            continue
        query_ends += 1
        columns = event.get("cols") or event.get("Cols") or {}
        keys = ("TextData", "textData", "text_data")
        text = (
            _first_text(columns, *keys) if isinstance(columns, dict) else None
        ) or _first_text(event, *keys)
        if text:
            queries.append(text)
    if not queries:
        raise ValueError(
            "The JSONL file contains no QueryEnd events with TextData "
            f"({query_ends} QueryEnd events, {bad_lines} unreadable lines)."
        )
    return queries, [None] * len(queries)


def normalize_users(raw_json: str) -> list[dict[str, str]]:
    """
    Parses an identity list into ``effectiveUserName``/``customData``/``roles``
    dictionaries.

    Accepts an array of user principal names or of objects with
    case-insensitive ``effectiveUserName``, ``customData`` and ``roles``
    (string or list) keys. An empty object is a slot without impersonation.
    """
    document = json.loads(raw_json.lstrip("\ufeff"))
    if not isinstance(document, list):
        raise ValueError("The identity list must be a JSON array.")
    users = []
    for item in document:
        if isinstance(item, str):
            if item.strip():
                users.append({**ANONYMOUS, "effectiveUserName": item.strip()})
            continue
        if not isinstance(item, dict):
            continue
        lower = {str(k).lower(): v for k, v in item.items()}
        name = lower.get("effectiveusername")
        name = name.strip() if isinstance(name, str) else ""
        custom = lower.get("customdata")
        custom = custom if isinstance(custom, str) else ""
        roles = lower.get("roles") or ""
        if isinstance(roles, list):
            roles = ",".join(str(r) for r in roles if isinstance(r, str) and r)
        roles = str(roles)
        if name or custom or roles or not item:
            users.append(
                {"effectiveUserName": name, "customData": custom, "roles": roles}
            )
    return users


def _resolve_local(path: str) -> tuple[Optional[str], str]:
    in_lakehouse = path == _LAKEHOUSE_MOUNT or path.startswith(_LAKEHOUSE_MOUNT + "/")
    if os.path.isfile(path):
        return path, f"{'attached lakehouse' if in_lakehouse else 'local path'}: {path}"
    if in_lakehouse and not os.path.isdir(_LAKEHOUSE_MOUNT):
        return None, (
            "no lakehouse is attached to this notebook. Attach the lakehouse "
            "that holds the file or use an abfss:// URL."
        )
    if in_lakehouse:
        return None, "the file was not found under Files/ in the attached lakehouse."
    return None, "the path does not exist on the notebook driver."


def _resolve(
    name: Optional[str], auto_discover: bool, exclude: Optional[str] = None
) -> tuple[Optional[str], str]:
    name = name.strip() if isinstance(name, str) else ""
    if name.startswith(("abfss://", "https://", "http://")):
        return name, f"OneLake: {name}"
    if name:
        if os.path.isabs(name):
            return _resolve_local(name)
        path = name if name.startswith(f"{_RESOURCES}/") else f"{_RESOURCES}/{name}"
        if os.path.isfile(path):
            return path, f"notebook Resources: {path}"
        return None, f"{path} was not found in notebook Resources."
    if auto_discover and os.path.isdir(_RESOURCES):
        skip = os.path.normpath(exclude) if exclude else None
        candidates = sorted(
            f
            for f in os.listdir(_RESOURCES)
            if f.lower().endswith((".json", ".jsonl"))
            and os.path.normpath(f"{_RESOURCES}/{f}") != skip
        )
        if len(candidates) == 1:
            path = f"{_RESOURCES}/{candidates[0]}"
            return path, f"notebook Resources: {path} (auto-discovered)"
        if candidates:
            return None, (
                f"{len(candidates)} JSON/JSONL files are in notebook Resources "
                f"({', '.join(candidates)}). Choose one."
            )
    return None, "(no resource)"


def _unresolved(kind: str, name: str, reason: str) -> NoReturn:
    raise FileNotFoundError(f"{kind} file {name!r}: {reason}\n{_SOURCES_HELP}")


def load_queries(
    queries_file: Optional[str],
    queries_inline: Iterable[str],
    *,
    read_remote: Optional[ReadRemote] = None,
    users_file: Optional[str] = None,
) -> tuple[list[str], list[Visual], str]:
    """
    Loads a workload from notebook Resources, the attached lakehouse or OneLake.

    Returns ``(queries, visuals, source_label)``. With no ``queries_file``, the
    only JSON/JSONL file in notebook Resources (other than ``users_file``) is
    used, otherwise ``queries_inline``.
    """
    users_path = _resolve(users_file, False)[0] if users_file else None
    path, source = _resolve(queries_file, True, exclude=users_path)
    if path is not None:
        text = _read_text(path, read_remote)
        try:
            if path.lower().endswith(".jsonl"):
                queries, visuals = normalize_queries_jsonl(text)
            else:
                queries, visuals = normalize_queries_with_visuals(text)
        except ValueError as exc:
            if source.endswith("(auto-discovered)"):
                raise ValueError(
                    f"{exc}\n{path} was picked as the only JSON/JSONL file in "
                    "notebook Resources. If it is an identity list, select it "
                    "as the users file or choose a workload file."
                ) from exc
            raise
        return queries, visuals, source
    if queries_file and queries_file.strip():
        _unresolved("Queries", queries_file, source)
    queries = [str(q) for q in queries_inline]
    return queries, [None] * len(queries), "inline queries"


def load_users(
    users_file: Optional[str],
    users_inline: Iterable[dict[str, Any]],
    *,
    read_remote: Optional[ReadRemote] = None,
) -> tuple[list[dict[str, str]], str]:
    """
    Loads the identity list. Returns ``(users, source_label)``; the list is
    never empty (no identities yields one slot without impersonation).
    """
    path, source = _resolve(users_file, False)
    if path is not None:
        users = normalize_users(_read_text(path, read_remote))
    elif users_file and users_file.strip():
        _unresolved("Users", users_file, source)
    else:
        inline = list(users_inline)
        if not inline:
            return [dict(ANONYMOUS)], "notebook user"
        users, source = normalize_users(json.dumps(inline)), "inline identities"
    if not users:
        return [dict(ANONYMOUS)], f"{source} (no users listed)"
    return users, source
