"""Migration closeout: a per-field conservation account and the completion gate (FR-90).

Every populated curation field of every inventoried asset gets exactly one outcome:

* ``migrated``: the value is in Fabric, checked against Fabric for this closeout;
* ``transformed``: in Fabric, but edited by a decision or merged from several sources;
* ``kept``: stays in Purview (no Fabric destination, coming later, not migrated yet,
  or changed in Fabric after the migration);
* ``unverifiable``: the source could not be read or the destination could not be
  checked; never counted as migrated and never as absent;
* ``intentionally_excluded``: a recorded decision excluded it.

The account is bound to the reviewed plan's fingerprint, the inventory snapshot and
the plan inputs; when any of them changes the closeout is STALE (AC-90.2). Building it
reads Purview's saved inventory and Fabric only; it writes nothing to either (AC-90.6).
Exports carry keys, outcomes and hashes, never description text or secrets (AC-77.4).
"""

import csv
import html
import io
from typing import Any, Dict, Iterable, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric import _glance as glance
from sempy_labs.migration._purview_to_fabric._redaction import safe_detail
from sempy_labs.migration._purview_to_fabric._report import RECOVERY_ACTIONS

MIGRATED = "migrated"
TRANSFORMED = "transformed"
KEPT = "kept"
UNVERIFIABLE = "unverifiable"
EXCLUDED = "intentionally_excluded"
OUTCOMES = (MIGRATED, TRANSFORMED, KEPT, UNVERIFIABLE, EXCLUDED)
OUTCOME_LABEL = {
    MIGRATED: "Migrated",
    TRANSFORMED: "Transformed",
    KEPT: "Kept in Purview",
    UNVERIFIABLE: "Unverifiable",
    EXCLUDED: "Intentionally excluded",
}
# The field recorded for an asset with no populated curation (it is still accounted for).
ASSET_FIELD = "asset"
FIELD_LABEL = dict(glance.CURATION_LABEL, **{ASSET_FIELD: "Asset (no curation)"})

NOT_A_RETIREMENT_VERDICT = (
    "Migration complete covers the inventoried scope this identity could read. It does "
    "not mean Purview can be retired safely or that the whole tenant was migrated."
)
NO_CHANGES = (
    "Generating the closeout or granting the gate changes nothing in Fabric or Purview."
)
_UNREAD_NOTE = (
    "Fields in this scope could not be read: they are unverifiable, the ones never read "
    "cannot be listed, and totals are lower bounds."
)
_COMPLETE = set(contract.COMPLETE_EXTRACTION_STATES)
_DONE = (contract.APPLIED, "done")
# Scopes a field's value is read from, besides the asset's own scope.
_PRIMARY_SCOPE = {"data_map": "data_map_assets", "unified_catalog": "data_assets"}
_FIELD_SCOPES = {
    ("data_map", "term"): ("data_map_glossary",),
    ("unified_catalog", "term"): ("data_asset_relationships", "glossary_terms"),
    ("unified_catalog", "product"): ("data_asset_relationships", "data_products"),
    ("unified_catalog", "cde"): (
        "data_asset_relationships",
        "critical_data_elements",
    ),
}
EXPORT_ROWS = 5000


def _experience(key: str) -> str:
    return str(key).split(":", 1)[0]


def _scopes_for(key: str, code: str) -> Tuple[str, ...]:
    experience = _experience(key)
    primary = _PRIMARY_SCOPE.get(experience)
    return ((primary,) if primary else ()) + _FIELD_SCOPES.get((experience, code), ())


def unread_scopes(extractions: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Scopes that were not read completely, each with an actionable next step."""

    rows = []
    for e in extractions:
        status = e.get("status")
        if status in _COMPLETE or status in (contract.NOT_EXTRACTED, contract.SKIPPED):
            continue
        detail = safe_detail(str(e.get("detail") or ""), 300) or None
        code = e.get("error_class") or status
        entity = glance_words(e.get("entity"))
        rows.append(
            {
                "entity": e.get("entity"),
                "experience": e.get("experience"),
                "status": status,
                "error_class": e.get("error_class"),
                "detail": detail,
                "next_action": RECOVERY_ACTIONS.get(status, RECOVERY_ACTIONS["failed"]),
                "message": (
                    f"{entity} could not be read completely ({code})"
                    + (f": {detail}" if detail else "")
                    + f". {RECOVERY_ACTIONS.get(status, RECOVERY_ACTIONS['failed'])}"
                ),
                "note": _UNREAD_NOTE,
            }
        )
    return rows


def glance_words(value: Any) -> str:
    text = str(value or "").replace("_", " ")
    return text[:1].upper() + text[1:]


def _full_values(index: glance.CurationIndex, key: str, code: str) -> List[str]:
    """The values a field's hash is computed from (full descriptions, not shortened)."""

    if code != "desc":
        return list(index.curation(key).get(code) or [])
    for k in [key] + index.twins.get(key, []):
        payload = (index.by_key.get(k) or {}).get("payload") or {}
        attributes = payload.get("attributes") or {}
        for text in (
            attributes.get("userDescription"),
            attributes.get("description"),
            payload.get("description"),
        ):
            if isinstance(text, str) and text.strip():
                return [text]
    return []


def _row(key, obj, code, outcome, note, values, op=None) -> Dict[str, Any]:
    return {
        "record_id": contract.payload_hash([key, code]),
        "source_key": key,
        "source_kind": _experience(key),
        "source_type": obj.get("source_type"),
        "name": obj.get("name"),
        "field": code,
        "outcome": outcome,
        "note": note,
        "value_hash": contract.payload_hash(values),
        "op_id": (op or {}).get("op_id"),
        "op_status": (op or {}).get("status"),
    }


def _hidden_note(hidden: Dict[str, Any]) -> str:
    """Why hidden work is intentionally excluded: the rule, or the person's review."""

    what = "Deferred" if hidden.get("status") == "deferred" else "Hidden"
    if hidden.get("rule"):
        return f"{what} by the policy rule '{hidden['rule']}'."
    return f"{what} by a recorded review."


def _op_outcome(
    op: Dict[str, Any],
    task: Optional[Dict[str, Any]],
    presence: Dict[str, Optional[bool]],
    overrides: Iterable[str],
) -> Tuple[str, str]:
    """The outcome of a field carried by one plan operation."""

    status = op.get("status")
    applied = task is not None and task.get("status") in _DONE
    if op.get("supersedes") and applied and op.get("included") is False:
        # The migration wrote it, Fabric changed it later and that change is kept.
        return (
            KEPT,
            "Changed in Fabric after the migration; the Fabric value is kept.",
        )
    if op.get("included") is False or status in ("excluded", "deferred"):
        return EXCLUDED, "Excluded by a recorded decision."
    if op.get("review_hidden"):
        return EXCLUDED, _hidden_note(op["review_hidden"])
    if any(str(w).startswith("Unverified") for w in op.get("warnings") or []):
        return (
            UNVERIFIABLE,
            "The Fabric value could not be checked; re-run the closeout when Fabric "
            "can be read.",
        )
    reshaped = op["op_id"] in overrides or len(op.get("source_keys") or []) > 1
    present = presence.get(op["op_id"]) if applied else None
    if status == "noop" and present is not False:
        if reshaped:
            return TRANSFORMED, "In Fabric as edited or merged by a decision."
        return MIGRATED, "In Fabric; checked for this closeout."
    if applied:
        if present is True:
            if reshaped:
                return TRANSFORMED, "In Fabric as edited or merged by a decision."
            return MIGRATED, "In Fabric; checked for this closeout."
        if present is False:
            return (
                KEPT,
                "Changed in Fabric after the migration; the Fabric value is kept.",
            )
        return (
            UNVERIFIABLE,
            "Applied, but the Fabric value could not be checked for this closeout.",
        )
    return KEPT, f"Not migrated yet ({str(status or 'unknown').replace('_', ' ')})."


def build_rows(
    objects: List[Dict[str, Any]],
    relationships: List[Dict[str, Any]],
    extractions: List[Dict[str, Any]],
    operations: Iterable[Dict[str, Any]],
    tasks: Dict[str, Dict[str, Any]],
    presence: Dict[str, Optional[bool]],
    overrides: Iterable[str],
) -> List[Dict[str, Any]]:
    """One row per populated field of each inventoried asset (FR-90, AC-90.1)."""

    overrides = set(overrides)
    index = glance.CurationIndex(objects, relationships)
    status_of = {e.get("entity"): e.get("status") for e in extractions}
    unread = {
        entity
        for entity, status in status_of.items()
        if status is not None
        and status not in _COMPLETE
        and status not in (contract.NOT_EXTRACTED, contract.SKIPPED)
    }
    carriers: Dict[Tuple[str, str], Dict[str, Any]] = {}
    primary: Dict[str, Dict[str, Any]] = {}
    for op in operations:
        code = glance._CARRIERS.get(op.get("kind"))
        for k in op.get("source_keys") or []:
            if code:
                carriers[(k, code)] = op
                if code == "desc" and op.get("owners"):
                    for owner_key in op["owners"].get("source_keys") or []:
                        carriers[(owner_key, "owner")] = op
            elif op.get("kind") in glance._PRIMARY:
                primary.setdefault(k, op)
    # A Unified Catalog twin's curation is accounted for on the asset it describes.
    twins = {
        src
        for target, srcs in index.twins.items()
        if target in index.by_key
        for src in srcs
    }
    rows: List[Dict[str, Any]] = []
    for key, obj in sorted(index.by_key.items()):
        if obj.get("object_type") not in ("asset", "data_asset") or key in twins:
            continue
        keys = [key] + index.twins.get(key, [])
        curation = index.curation(key)
        populated = [c for c, _, _ in glance.CURATION if curation.get(c)]
        before = len(rows)
        for code, _, _ in glance.CURATION:
            missing = sorted(
                {s for k in keys for s in _scopes_for(k, code) if s in unread}
            )
            values = _full_values(index, key, code)
            if code not in populated:
                if missing and code in {c for (_, c) in _FIELD_SCOPES}:
                    rows.append(
                        _row(
                            key,
                            obj,
                            code,
                            UNVERIFIABLE,
                            f"Could not be read ({', '.join(missing)}); whether it is "
                            "populated is unknown.",
                            [],
                        )
                    )
                continue
            op = carriers.get((key, code)) or next(
                (carriers[(k, code)] for k in keys if (k, code) in carriers), None
            )
            if missing:
                outcome, note = (
                    UNVERIFIABLE,
                    f"Its source scope was not read completely ({', '.join(missing)}).",
                )
            elif code in glance._LATER_CODES:
                outcome, note = (
                    KEPT,
                    "Deferred - coming later; kept in Purview and not projected.",
                )
            elif code == "owner":
                owners = (op or {}).get("owners") or {}
                outcome, note = KEPT, owners.get("reason") or (
                    "Kept in Purview; owners and experts stay Later, never become Fabric permissions."
                )
                if owners.get("status") == "excluded":
                    outcome = EXCLUDED
                elif owners.get("status") == "description":
                    task = tasks.get(op["op_id"]) or tasks.get(
                        op.get("supersedes") or ""
                    )
                    outcome, note = _op_outcome(op, task, presence, overrides)
                    if outcome in (MIGRATED, TRANSFORMED):
                        outcome, note = (
                            TRANSFORMED,
                            "Transformed into description by Policy Concepts > Owners and experts.",
                        )
            elif op is None:
                outcome, note = KEPT, "No Fabric destination planned for it."
            else:
                task = tasks.get(op["op_id"]) or tasks.get(op.get("supersedes") or "")
                outcome, note = _op_outcome(op, task, presence, overrides)
            rows.append(_row(key, obj, code, outcome, note, values, op))
        if len(rows) == before:
            op = primary.get(key)
            status = (op or {}).get("status")
            if op is None:
                outcome, note = KEPT, "No Fabric destination planned for it."
            elif op.get("included") is False or status in ("excluded", "deferred"):
                outcome, note = EXCLUDED, "Excluded by a recorded decision."
            elif op.get("review_hidden"):
                outcome, note = EXCLUDED, _hidden_note(op["review_hidden"])
            elif status in ("applied", "done", "noop"):
                outcome, note = MIGRATED, "Its Fabric landing exists."
            else:
                outcome, note = KEPT, (
                    f"Not migrated yet ({str(status).replace('_', ' ')})."
                )
            rows.append(_row(key, obj, ASSET_FIELD, outcome, note, [], op))
    return rows


def counts(rows: Iterable[Dict[str, Any]]) -> Dict[str, int]:
    found = {o: 0 for o in OUTCOMES}
    for r in rows:
        found[r["outcome"]] += 1
    return found


def summary(rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Counts by source kind, field and outcome (the default, small export)."""

    found: Dict[Tuple[str, str, str], int] = {}
    for r in rows:
        k = (r["source_kind"], r["field"], r["outcome"])
        found[k] = found.get(k, 0) + 1
    return [
        {"source_kind": s, "field": f, "outcome": o, "count": n}
        for (s, f, o), n in sorted(found.items())
    ]


def fingerprint(rows, plan_fingerprint, snapshot_id) -> str:
    """Stable identity of the account: unchanged when regenerated from the same facts."""

    return contract.payload_hash(
        {
            "rows": sorted(
                [r["record_id"], r["outcome"], r["value_hash"]] for r in rows
            ),
            "plan": plan_fingerprint,
            "snapshot": snapshot_id,
        }
    )


def stale_reasons(
    record: Dict[str, Any],
    plan: Optional[Dict[str, Any]],
    snapshot: Optional[Dict[str, Any]],
    inputs: str,
) -> List[str]:
    """Why a saved closeout no longer describes the migration (AC-90.2)."""

    reasons = []
    if snapshot is None or record.get("snapshot_id") != snapshot.get("snapshot_id"):
        reasons.append("the inventory changed")
    if plan is None or (
        record.get("plan_id") != plan.get("plan_id")
        or record.get("plan_fingerprint") != plan.get("fingerprint")
    ):
        reasons.append("the plan changed")
    if record.get("inputs") != inputs:
        reasons.append("decisions or task outcomes changed")
    return reasons


def gate(
    record: Optional[Dict[str, Any]],
    stale: List[str],
    acceptance: Optional[Dict[str, Any]],
    fresh: bool,
) -> Dict[str, Any]:
    """The 'migration complete' gate (AC-90.3): all checks, never a retirement verdict."""

    record = record or {}
    tallies = record.get("counts") or {}
    checks = [
        {
            "key": "reads_complete",
            "title": "Complete reads (no incomplete scope)",
            "ok": bool(record) and bool(record.get("reads_complete")),
        },
        {
            "key": "fabric_checked",
            "title": "Fresh Fabric check for this closeout",
            "ok": bool(record)
            and fresh
            and not stale
            and not record.get("fabric_check_failures"),
        },
        {
            "key": "all_verified",
            "title": "No unverifiable field",
            "ok": bool(record) and not tallies.get(UNVERIFIABLE),
        },
        {
            "key": "kept_accepted",
            "title": "A person accepted the fields kept in Purview",
            "ok": bool(acceptance)
            and acceptance.get("fingerprint") == record.get("fingerprint")
            and not stale,
        },
    ]
    complete = bool(record) and not stale and all(c["ok"] for c in checks)
    return {
        "complete": complete,
        "stale": bool(stale),
        "stale_reasons": stale,
        "checks": checks,
        # An acceptance lapses with the closeout it was given for (AC-90.2).
        "accepted": None if stale else acceptance,
        "statement": NOT_A_RETIREMENT_VERDICT,
        "changes": NO_CHANGES,
    }


# -- exports -------------------------------------------------------------------------
def to_csv(rows: List[Dict[str, Any]], full: bool = False) -> str:
    """The summary CSV (by source kind, field and outcome), or every field when ``full``."""

    out = io.StringIO()
    if full:
        columns = [
            "record_id",
            "source_kind",
            "source_key",
            "source_type",
            "field",
            "outcome",
            "note",
            "value_hash",
            "op_id",
            "op_status",
        ]
        data = rows
    else:
        return summary_csv(summary(rows))
    writer = csv.DictWriter(
        out, fieldnames=columns, extrasaction="ignore", lineterminator="\n"
    )
    writer.writeheader()
    for r in data:
        writer.writerow({c: _csv_cell(r.get(c)) for c in columns})
    return out.getvalue()


def summary_csv(data: List[Dict[str, Any]]) -> str:
    """The summary CSV from its counts (by source kind, field and outcome)."""

    out = io.StringIO()
    columns = ["source_kind", "field", "outcome", "count"]
    writer = csv.DictWriter(
        out, fieldnames=columns, extrasaction="ignore", lineterminator="\n"
    )
    writer.writeheader()
    for r in data:
        writer.writerow({c: _csv_cell(r.get(c)) for c in columns})
    return out.getvalue()


def _csv_cell(value: Any) -> Any:
    # Spreadsheet formula injection: a leading =, +, - or @ is quoted as text.
    if isinstance(value, str) and value[:1] in ("=", "+", "-", "@"):
        return "'" + value
    return value


def to_html(closeout: Dict[str, Any], account: Optional[str] = None) -> str:
    """A small, self-contained HTML summary; every value is escaped."""

    e = html.escape
    g = closeout.get("gate") or {}
    c = closeout.get("counts") or {}
    state = (
        "STALE"
        if g.get("stale")
        else "Migration complete" if g.get("complete") else "Not complete"
    )
    parts = [
        "<!doctype html><html><head><meta charset='utf-8'>",
        "<title>Purview to Fabric migration closeout</title>",
        "<style>body{font-family:Segoe UI,sans-serif;margin:24px;color:#242424}"
        "table{border-collapse:collapse;margin:8px 0}td,th{border:1px solid #d1d1d1;"
        "padding:4px 8px;text-align:left}th{background:#f5f5f5}.num{text-align:right}"
        ".stale{color:#b10e1c;font-weight:600}</style></head><body>",
        "<h1>Migration closeout</h1>",
        f"<p class='{'stale' if g.get('stale') else ''}'>{e(state)}"
        + (f" ({e(', '.join(g.get('stale_reasons') or []))})" if g.get("stale") else "")
        + "</p>",
        "<table>",
    ]
    for label, value in (
        ("Purview account", account),
        ("Generated", closeout.get("generated_at")),
        ("Generated by", closeout.get("generated_by")),
        ("Inventory snapshot", closeout.get("snapshot_id")),
        ("Plan revision", closeout.get("plan_revision")),
        ("Plan fingerprint", closeout.get("plan_fingerprint")),
        ("Closeout fingerprint", closeout.get("fingerprint")),
        ("Fabric checked", closeout.get("fabric_checked_at")),
    ):
        parts.append(f"<tr><th>{e(label)}</th><td>{e(str(value or ''))}</td></tr>")
    parts.append("</table><h2>Fields by outcome</h2><table>")
    parts.append("<tr><th>Outcome</th><th>Fields</th></tr>")
    for o in OUTCOMES:
        parts.append(
            f"<tr><td>{e(OUTCOME_LABEL[o])}</td><td class='num'>{int(c.get(o, 0))}</td></tr>"
        )
    parts.append(
        f"<tr><th>Total</th><th class='num'>{int(closeout.get('total') or 0)}</th></tr>"
    )
    parts.append("</table><h2>Gate</h2><table>")
    for check in g.get("checks") or []:
        parts.append(
            f"<tr><td>{e(check['title'])}</td><td>{'yes' if check['ok'] else 'no'}</td></tr>"
        )
    parts.append("</table>")
    unread = closeout.get("unread_scopes") or []
    if unread:
        parts.append("<h2>Scopes not read completely</h2><ul>")
        parts.extend(f"<li>{e(u['message'])}</li>" for u in unread)
        parts.append("</ul>")
    parts.append("<h2>By source and field</h2><table>")
    parts.append(
        "<tr><th>Source</th><th>Field</th><th>Outcome</th><th>Fields</th></tr>"
    )
    for s in closeout.get("summary") or []:
        parts.append(
            f"<tr><td>{e(glance_words(s['source_kind']))}</td>"
            f"<td>{e(FIELD_LABEL.get(s['field'], s['field']))}</td>"
            f"<td>{e(OUTCOME_LABEL[s['outcome']])}</td><td class='num'>{int(s['count'])}</td></tr>"
        )
    parts.append("</table>")
    parts.append(f"<p>{e(NOT_A_RETIREMENT_VERDICT)} {e(NO_CHANGES)}</p>")
    parts.append("</body></html>")
    return "\n".join(parts)


def evidence_name(text: str, extension: str) -> str:
    """Evidence files are named by the hash of their own content."""

    digest = contract.payload_hash(text)[:16]
    return f"purview-to-fabric-closeout-{digest}.{extension}"
