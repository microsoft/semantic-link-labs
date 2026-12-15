"""Versioned, machine-readable migration-state contract (spec FR-42, FR-43).

The state is a JSON-serializable document made of record collections. Every
record carries a stable ``record_id`` and a ``revision``; a changed record is
saved as a new revision, so earlier revisions remain in the persisted history.
Records are plain dictionaries: properties this version does not know about
are carried through a read-modify-save cycle untouched (AC-42.4).
"""

import copy
import hashlib
import json
import pickle
import re
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

CONTRACT_NAME = "sempy_labs.purview_to_fabric.state"
# Version 2 stores plan operations as rows of ``plan_operations`` (only the
# operations a revision changes) instead of inside each plan record; version 1
# state opens and is converted on load (see split_inline_plans).
CONTRACT_VERSION = 2
# Versions this release can open. Upgrades are registered in _UPGRADES.
SUPPORTED_CONTRACT_VERSIONS = (2,)

COLLECTIONS = (
    "migration",
    "snapshots",
    "extractions",
    "source_objects",
    "relationships",
    "suggestions",
    "decisions",
    "plans",
    "approvals",
    "tasks",
    "events",
    # Added in this release; earlier releases keep them untouched (JSON stores
    # carry unknown collections through, lakehouse stores never read their tables).
    "proposals",
    "comments",
    # Contract version 2: one row per operation a plan revision wrote.
    "plan_operations",
)
# What Purview said, kept exactly as read; every other collection stores tenant IDs
# only as keys (AC-42.10).
SOURCE_COLLECTIONS = ("snapshots", "extractions", "source_objects", "relationships")
# Collections stores do not read when a migration is opened: they are read in
# pieces, on demand (plan operations of the revisions a plan is made of).
LAZY_COLLECTIONS = ("plan_operations",)
# Plan records of version 2 keep their operations as plan_operations rows.
PLAN_STORAGE_FORMAT = "delta"
# A version 1 plan record that is not the latest of its kind: its operations are
# kept only in the pre-upgrade state (the JSON backup or the Delta history).
PLAN_NOT_KEPT = "not_kept"

# ---------------------------------------------------------------------------
# Vocabulary
# ---------------------------------------------------------------------------
# MVP dispositions (spec "MVP coverage contract").
EXECUTE = "Execute"
GUIDED = "Guided"
PRESERVE = "Preserve/defer"
GAP = "Gap"
STRETCH = "Stretch"
DISPOSITIONS = (EXECUTE, GUIDED, PRESERVE, GAP, STRETCH)

# Operation outcome states (AC-35.1).
PLANNED = "planned"
APPROVED = "approved"
APPLIED = "applied"
PENDING = "pending"
BLOCKED = "blocked"
UNCERTAIN = "uncertain"
DEFERRED = "deferred"
FAILED = "failed"
REVERSED = "reversed"
OPERATION_STATES = (
    PLANNED,
    APPROVED,
    APPLIED,
    PENDING,
    BLOCKED,
    UNCERTAIN,
    DEFERRED,
    FAILED,
    REVERSED,
)

# Extraction (per source entity) outcomes.
EXTRACTED = "extracted"
EXTRACTED_EMPTY = "extracted_empty"
PARTIAL = "partial"
DENIED = "denied"
EXTRACTION_FAILED = "failed"
NOT_PRESENT = "not_present"
NOT_EXTRACTED = "not_extracted"
SKIPPED = "skipped"
# A scope whose details are being saved in steps; an interrupted inventory resumes it.
EXTRACTION_IN_PROGRESS = "in_progress"
EXTRACTION_STATES = (
    EXTRACTED,
    EXTRACTED_EMPTY,
    PARTIAL,
    DENIED,
    EXTRACTION_FAILED,
    NOT_PRESENT,
    NOT_EXTRACTED,
    SKIPPED,
    EXTRACTION_IN_PROGRESS,
)
# Outcomes after which the entity is fully known (empty included, AC-04.2).
COMPLETE_EXTRACTION_STATES = (EXTRACTED, EXTRACTED_EMPTY, NOT_PRESENT)

# Snapshot status.
SNAPSHOT_IN_PROGRESS = "in_progress"
SNAPSHOT_COMPLETE = "complete"
SNAPSHOT_INCOMPLETE = "incomplete"

# Permission check results (FR-02); a check that would need a write is UNKNOWN.
AUTHORIZED = "authorized"
DENIED_PERMISSION = "denied"
UNKNOWN = "unknown"


class StateCompatibilityError(Exception):
    """The saved state cannot be used by this version (AC-37.3, AC-43.4)."""


_BOOKKEEPING_FIELDS = ("revision", "saved_at", "contract_version")


def _comparable(record: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in record.items() if k not in _BOOKKEEPING_FIELDS}


# How often a wait for a background read returns to Python, so an action's time limit
# (an exception raised in its thread, see _watchdog.py) can stop it: a wait without a
# timeout blocks in C and is never interrupted.
RESULT_POLL_SECONDS = 0.25


def interruptible_result(future: Any, poll: float = RESULT_POLL_SECONDS) -> Any:
    """``future.result()``, waited for in short steps."""

    import concurrent.futures

    while True:
        try:
            return future.result(timeout=poll)
        except concurrent.futures.TimeoutError:
            continue
        except TypeError:
            # A future-like object without a timeout.
            return future.result()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def identity_key(value: Any) -> Any:
    """An opaque ``sha256:`` key for an identifier of the connection scope (the tenant ID
    or a service principal's client ID, AC-42.10): enough to tell that it changed,
    without keeping it. A value already given as a key, or empty, is returned as is."""

    if value is None or value == "":
        return value
    text = str(value).strip()
    if text.startswith("sha256:"):
        return text
    return "sha256:" + hashlib.sha256(text.lower().encode("utf-8")).hexdigest()[:24]


# Per-person decision subjects embed the tenant: ``auth|<tenant>|<object ID>`` (the
# remembered Purview sign-in) and ``visit|<tenant>|<object ID>`` (last visit).
_IDENTITY_SUBJECT = re.compile(r"^((?:auth|visit)\|)([^|]+)(\|.*)$", re.S)


def key_identity_subject(value: Any) -> Any:
    """A per-person subject with its tenant as a key (AC-42.10); any other value as
    is. Both shapes name the same person: compare subjects after this."""

    if not isinstance(value, str) or not value.startswith(("auth|", "visit|")):
        return value
    match = _IDENTITY_SUBJECT.match(value)
    if match is None or match.group(2).startswith("sha256:"):
        return value
    return match.group(1) + identity_key(match.group(2)) + match.group(3)


def key_tenant_ids(value: Any) -> Any:
    """``value`` with every ``tenant_id`` (at any depth) as a ``sha256:`` key
    (AC-42.10): the tenant is implied by the migration, so a principal or author is
    told apart by its object ID, which stays clear for matching."""

    if isinstance(value, dict):
        return {
            k: (
                identity_key(v)
                if k == "tenant_id" and isinstance(v, str)
                else key_tenant_ids(v)
            )
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [key_tenant_ids(v) for v in value]
    return key_identity_subject(value)


def has_clear_tenant_id(value: Any) -> bool:
    """Whether a ``tenant_id`` anywhere in ``value`` is still in clear."""

    if isinstance(value, dict):
        return any(
            (
                k == "tenant_id"
                and isinstance(v, str)
                and v.strip() != ""
                and not v.strip().startswith("sha256:")
            )
            or has_clear_tenant_id(v)
            for k, v in value.items()
        )
    if isinstance(value, list):
        return any(has_clear_tenant_id(v) for v in value)
    return key_identity_subject(value) is not value


def scrub_tenant_record(collection: str, record: Any) -> Any:
    """A saved row's record with its tenant IDs as keys, or None when it has none in
    clear or is source data (see ``scrub_tenant_ids``). A plan operation row keeps a
    matching ``op_hash``: only the identifier changed."""

    if (
        collection in SOURCE_COLLECTIONS
        or not isinstance(record, dict)
        or not has_clear_tenant_id(record)
    ):
        return None
    scrubbed = key_tenant_ids(record)
    if (
        collection == "plan_operations"
        and isinstance(scrubbed.get("operation"), dict)
        and scrubbed.get("op_hash")
    ):
        scrubbed["op_hash"] = payload_hash(scrubbed["operation"])
    return scrubbed


def same_identity_key(a: Any, b: Any) -> bool:
    """Whether two identifiers, clear or hashed, name the same identity."""

    return bool(a) and bool(b) and identity_key(a) == identity_key(b)


def new_id() -> str:
    return str(uuid.uuid4())


_BARE_ID = re.compile(r"[0-9a-fA-F]{8}(-?[0-9a-fA-F]{4}){3}-?[0-9a-fA-F]{12}")


def name_key(name: Any) -> str:
    """How Fabric compares display names: case, Unicode form and spacing aside
    ("Contoso  Sales " is "contoso sales")."""

    import unicodedata

    return " ".join(unicodedata.normalize("NFKC", str(name or "")).split()).casefold()


def principal_name(
    principal: Dict[str, Any], known: Optional[Dict[str, str]] = None
) -> str:
    """A user's or group's display name, never a bare object ID: a name ``known``
    for its ID (any casing), else ``Unnamed user …1a2b`` when nothing names it."""

    pid = str(principal.get("id") or principal.get("object_id") or "")
    for name in (principal.get("name"), (known or {}).get(pid.casefold())):
        name = str(name or "").strip()
        if name and name.casefold() != pid.casefold() and not _BARE_ID.fullmatch(name):
            return name
    kind = "group" if principal.get("type") == "Group" else "user"
    return f"Unnamed {kind} \u2026{pid[-4:]}" if pid else f"Unnamed {kind}"


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, default=str)


def payload_hash(value: Any) -> str:
    """Stable hash of a payload, used to tell source revisions apart."""

    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


# Purview reports some values that change without any metadata change (seen live):
# relationship lists come back in a different order on each read, and built-in
# type definitions carry replica-specific timestamps. They are ignored when telling
# source revisions apart; the payload itself is kept exactly as read.
_TYPE_DEFINITION_OBJECTS = ("classification", "custom_attribute_template")
_TYPE_DEFINITION_BOOKKEEPING = ("createTime", "updateTime")


def revision_hash(object_type: str, payload: Dict[str, Any]) -> str:
    """Hash of the metadata a source object carries, used to detect source changes."""

    view = dict(payload)
    if object_type in _TYPE_DEFINITION_OBJECTS:
        for field in _TYPE_DEFINITION_BOOKKEEPING:
            view.pop(field, None)
    related = view.get("relationshipAttributes")
    if isinstance(related, dict):
        view["relationshipAttributes"] = {
            name: (
                sorted(value, key=canonical_json) if isinstance(value, list) else value
            )
            for name, value in related.items()
        }
    return payload_hash(view)


def object_key(experience: str, object_type: str, source_id: Any) -> str:
    """Stable identity of a source object across snapshots."""

    return f"{experience}:{object_type}:{source_id}"


# ---------------------------------------------------------------------------
# Record builders
# ---------------------------------------------------------------------------
def make_migration(
    tenant_id: Optional[str],
    purview_account: str,
    workspace_id: Optional[str],
    workspace_name: Optional[str],
    actor: Optional[str],
    migration_id: Optional[str] = None,
    owner: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    migration_id = migration_id or new_id()
    return {
        "record_id": migration_id,
        "migration_id": migration_id,
        "tenant_id": identity_key(tenant_id),
        "source": {"purview_account": purview_account},
        "destination": {"workspace_id": workspace_id, "workspace_name": workspace_name},
        "created_at": utc_now(),
        "created_by": actor,
        # Who runs the migration (the creator): run handoffs open their receivers'
        # request view instead of the full tool (FR-44). Older state has none; the
        # creator's name stands in for it (see _proposals.migration_owner).
        "owner": {
            "actor": actor,
            "tenant_id": (owner or {}).get("tenant_id"),
            "object_id": (owner or {}).get("object_id"),
        },
    }


def make_snapshot(
    migration_id: str, actor: Optional[str], scope: Dict[str, Any]
) -> Dict[str, Any]:
    snapshot_id = new_id()
    return {
        "record_id": snapshot_id,
        "snapshot_id": snapshot_id,
        "migration_id": migration_id,
        "kind": "inventory",
        "status": SNAPSHOT_IN_PROGRESS,
        "scope": scope,
        "started_at": utc_now(),
        "completed_at": None,
        "actor": actor,
        "source_revision": None,
        "counts": {},
    }


def make_extraction(
    snapshot_id: str,
    entity: str,
    experience: str,
    status: str,
    row_count: int = 0,
    pages: int = 0,
    error_class: Optional[str] = None,
    detail: Optional[str] = None,
) -> Dict[str, Any]:
    return {
        "record_id": f"{snapshot_id}|{entity}",
        "snapshot_id": snapshot_id,
        "entity": entity,
        "experience": experience,
        "status": status,
        "row_count": row_count,
        "pages": pages,
        "error_class": error_class,
        "detail": detail,
        "recorded_at": utc_now(),
    }


def make_source_object(
    snapshot_id: str,
    experience: str,
    object_type: str,
    source_id: Any,
    name: Optional[str],
    payload: Dict[str, Any],
    source_type: Optional[str] = None,
    qualified_name: Optional[str] = None,
    parent_key: Optional[str] = None,
) -> Dict[str, Any]:
    key = object_key(experience, object_type, source_id)
    return {
        "record_id": f"{snapshot_id}|{key}",
        "snapshot_id": snapshot_id,
        "object_key": key,
        "experience": experience,
        "object_type": object_type,
        "source_id": str(source_id),
        "name": name,
        "qualified_name": qualified_name,
        "source_type": source_type,
        "parent_key": parent_key,
        "payload": payload,
        "payload_hash": revision_hash(object_type, payload),
    }


def make_relationship(
    snapshot_id: str,
    from_key: str,
    relation: str,
    to_key: str,
    properties: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    return {
        "record_id": f"{snapshot_id}|{from_key}|{relation}|{to_key}",
        "snapshot_id": snapshot_id,
        "from_key": from_key,
        "relation": relation,
        "to_key": to_key,
        "properties": properties or {},
    }


def make_suggestion(
    migration_id: str,
    source_key: str,
    operation: str,
    proposed: Dict[str, Any],
    alternatives: Optional[List[Dict[str, Any]]] = None,
    basis: Optional[str] = None,
    snapshot_id: Optional[str] = None,
) -> Dict[str, Any]:
    suggestion_id = new_id()
    return {
        "record_id": suggestion_id,
        "suggestion_id": suggestion_id,
        "migration_id": migration_id,
        "snapshot_id": snapshot_id,
        "source_key": source_key,
        "operation": operation,
        "proposed": proposed,
        "alternatives": alternatives or [],
        "basis": basis,
        "created_at": utc_now(),
    }


def make_decision(
    migration_id: str,
    suggestion_id: Optional[str],
    source_key: str,
    choice: str,
    destination: Optional[Dict[str, Any]],
    actor: Optional[str],
    reason: Optional[str] = None,
) -> Dict[str, Any]:
    """An actor's choice, kept distinct from the suggestion it answers (AC-42.2)."""

    decision_id = new_id()
    return {
        "record_id": decision_id,
        "decision_id": decision_id,
        "migration_id": migration_id,
        "suggestion_id": suggestion_id,
        "source_key": source_key,
        "choice": choice,
        "destination": destination,
        "provenance": {"actor": actor, "decided_at": utc_now(), "reason": reason},
    }


def make_task(
    migration_id: str,
    operation: str,
    scope: Dict[str, Any],
    plan_revision: Optional[str] = None,
    dependencies: Optional[List[str]] = None,
    assignment: Optional[str] = None,
    wave: Optional[str] = None,
    task_id: Optional[str] = None,
) -> Dict[str, Any]:
    """A unit of approved work and its full history (AC-42.3).

    Plan operations use their deterministic operation ID as ``task_id`` so the
    same operation keeps one task across plan revisions and sessions.
    """

    task_id = task_id or new_id()
    return {
        "record_id": task_id,
        "task_id": task_id,
        "migration_id": migration_id,
        "operation": operation,
        "scope": scope,
        "dependencies": list(dependencies or []),
        "assignment": assignment,
        "wave": wave,
        "plan_revision": plan_revision,
        "approval": None,
        "status": PLANNED,
        "outcomes": [],
        "history": [{"at": utc_now(), "status": PLANNED}],
    }


def make_plan(
    migration_id: str,
    snapshot_id: Optional[str],
    revision: int,
    operations: List[Dict[str, Any]],
    fingerprint: str,
    actor: Optional[str],
    kind: str = "plan",
) -> Dict[str, Any]:
    """One revision of a migration plan (FR-09, FR-10).

    The record holds the revision's identity and summary; its operations are
    saved as ``plan_operations`` rows (see ``_plan_storage``). The plan ID carries
    a unique suffix, so two sessions that revise the plan at the same moment
    write two distinct revisions instead of overwriting one another.
    """

    plan_id = f"{migration_id}|{kind}|{revision}|{uuid.uuid4().hex[:12]}"
    return {
        "record_id": plan_id,
        "plan_id": plan_id,
        "migration_id": migration_id,
        "snapshot_id": snapshot_id,
        "revision": revision,
        "fingerprint": fingerprint,
        "operation_count": len(operations),
        "created_at": utc_now(),
        "created_by": actor,
    }


def organization_of(op: Dict[str, Any]) -> Dict[str, Any]:
    """The organizational facts of an operation: its assignment, wave and priority
    (empty when none are set)."""

    organization = {
        # A tenant ID counts as its key, so re-keyed state voids no approval.
        "assignment": key_tenant_ids(op.get("assignment")),
        "wave": op.get("wave"),
        "priority": (op.get("priority") or {}).get("level"),
    }
    return {k: v for k, v in organization.items() if v}


def revision_fingerprint(op: Dict[str, Any]) -> str:
    """What tells one plan revision's operation from another's: its content and its
    organization (a reassignment is a new revision), as frozen when planned. Not
    what an approval is checked against: that is the content alone (see
    ``_planning.approval_key``). Rows saved before the two were apart hold it as
    their ``fingerprint``."""

    return op.get("revision_fingerprint") or op["fingerprint"]


def organized_fingerprint(op: Dict[str, Any]) -> Optional[str]:
    """The content fingerprint combined with the organization, or None when the
    operation has no organization (its revision fingerprint is its content)."""

    organization = organization_of(op)
    if not organization:
        return None
    return payload_hash(
        {
            "core": op.get("core_fingerprint") or op["fingerprint"],
            "organization": organization,
        }
    )


def plan_signature(operations: List[Dict[str, Any]]) -> str:
    """What tells two plans apart for people: identity, fingerprint, status,
    inclusion, blockers, warnings and choice of every operation, in order."""

    return payload_hash(
        [
            (
                op["op_id"],
                revision_fingerprint(op),
                op["status"],
                op["included"],
                op["blockers"],
                op["warnings"],
                op["choice"],
            )
            for op in operations
        ]
    )


def make_plan_operation(
    plan: Dict[str, Any], op: Dict[str, Any], position: int, op_hash: str
) -> Dict[str, Any]:
    """One operation as written by one plan revision (contract version 2)."""

    return {
        "record_id": f"{plan['plan_id']}|{op['op_id']}",
        "migration_id": plan["migration_id"],
        "plan_id": plan["plan_id"],
        "plan_revision": plan["revision"],
        "op_id": op["op_id"],
        "position": position,
        "op_hash": op_hash,
        "operation": op,
    }


def split_inline_plans(
    document: Dict[str, Any],
) -> Tuple[Dict[str, Any], List[Tuple[str, str]]]:
    """Move operations kept inside version 1 plan records into plan_operations rows.

    The latest plan of each kind keeps its operations, as the base of later
    revisions; earlier version 1 revisions keep their summary, and their
    operations stay in the pre-upgrade state only. Returns the document (a copy
    when anything changed; the input is never modified) and the
    ``(collection, record_id)`` of every record written by the conversion, which
    the caller saves.
    """

    inline = [p for p in document.get("plans") or [] if "operations" in p]
    if not inline:
        return document, []
    latest: Dict[str, Dict[str, Any]] = {}
    for plan in inline:
        kind = plan.get("kind", "migration")
        if kind not in latest or plan["revision"] > latest[kind]["revision"]:
            latest[kind] = plan
    keep = {id(p) for p in latest.values()}
    converted = dict(document)
    plans, rows, written = [], list(document.get("plan_operations") or []), []
    for plan in document.get("plans") or []:
        if "operations" not in plan:
            plans.append(plan)
            continue
        operations = plan["operations"]
        header = {k: v for k, v in plan.items() if k != "operations"}
        header["operation_count"] = len(operations)
        header["contract_version"] = CONTRACT_VERSION
        if id(plan) in keep:
            header["storage"] = {
                "format": PLAN_STORAGE_FORMAT,
                "base": plan["plan_id"],
                "depth": 1,
                "written": len(operations),
                "since_base": 0,
                "converted": True,
            }
            for position, op in enumerate(operations):
                row = make_plan_operation(header, op, position, payload_hash(op))
                row.update(revision=1, contract_version=CONTRACT_VERSION)
                rows.append(row)
                written.append(("plan_operations", row["record_id"]))
        else:
            header["storage"] = {"format": PLAN_NOT_KEPT}
        plans.append(header)
        written.append(("plans", header["record_id"]))
    converted["plans"] = plans
    converted["plan_operations"] = rows
    return converted, written


def make_approval(
    migration_id: str,
    plan: Dict[str, Any],
    operation_fingerprints: Dict[str, str],
    actor: Optional[str],
    organizations: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    """An actor's explicit approval of a subset of one plan revision (FR-11).

    ``organizations`` are the approved operations' assignment, wave and priority
    (apart from their content fingerprints)."""

    approval_id = new_id()
    extra = {"organizations": dict(organizations)} if organizations is not None else {}
    return {
        **extra,
        "record_id": approval_id,
        "approval_id": approval_id,
        "migration_id": migration_id,
        "plan_id": plan["plan_id"],
        "plan_revision": plan["revision"],
        "plan_fingerprint": plan["fingerprint"],
        "operations": dict(operation_fingerprints),
        "actor": actor,
        "approved_at": utc_now(),
        "revoked": False,
    }


def make_event(
    migration_id: str, kind: str, actor: Optional[str], properties: Dict[str, Any]
) -> Dict[str, Any]:
    """A local report event (spec Telemetry & Analytics); never sent anywhere."""

    event_id = new_id()
    return {
        "record_id": event_id,
        "migration_id": migration_id,
        "kind": kind,
        "actor": actor,
        "at": utc_now(),
        "properties": properties,
    }


PROPOSAL_OPEN = "open"
PROPOSAL_DONE = "closed"
PROPOSAL_WITHDRAWN = "withdrawn"
CHANGE_OPEN = "open"
CHANGE_ACCEPTED = "accepted"
CHANGE_REJECTED = "rejected"
CHANGE_WITHDRAWN = "withdrawn"


def make_proposal(
    migration_id: str,
    plan_revision: Optional[int],
    changes: List[Dict[str, Any]],
    author: Optional[str],
    author_identity: Optional[Dict[str, Any]],
    provenance: Optional[Dict[str, Any]],
    title: Optional[str] = None,
    rationale: Optional[str] = None,
    evidence: Optional[str] = None,
) -> Dict[str, Any]:
    """Suggested plan changes awaiting a person's review.

    ``author`` is the Fabric identity that recorded it; ``provenance`` is what
    the author declared about how it was produced (for example an AI agent and
    model). Provenance is audit metadata only and grants nothing.
    """

    proposal_id = new_id()
    return {
        "record_id": proposal_id,
        "proposal_id": proposal_id,
        "migration_id": migration_id,
        "plan_revision": plan_revision,
        "title": title,
        "rationale": rationale,
        "evidence": evidence,
        "changes": changes,
        "author": author,
        "author_identity": author_identity,
        "provenance": provenance,
        "status": PROPOSAL_OPEN,
        "created_at": utc_now(),
    }


def make_comment(
    migration_id: str,
    subject: str,
    text: str,
    author: Optional[str],
    author_identity: Optional[Dict[str, Any]],
    provenance: Optional[Dict[str, Any]],
    kind: str = "comment",
) -> Dict[str, Any]:
    """A note on an operation, source object, proposal or the migration (``kind``
    ``comment``), or a request for a person's review (``review_request``)."""

    comment_id = new_id()
    return {
        "record_id": comment_id,
        "comment_id": comment_id,
        "migration_id": migration_id,
        "subject": subject,
        "kind": kind,
        "text": text,
        "author": author,
        "author_identity": author_identity,
        "provenance": provenance,
        "created_at": utc_now(),
        "resolved_by": None,
        "resolved_at": None,
    }


# ---------------------------------------------------------------------------
# State document
# ---------------------------------------------------------------------------


# Byte strings every record holding a tenant ID in clear contains (as pickled).
_TENANT_MARKS = (b"tenant_id", b"auth|", b"visit|")


def _copy(value: Any) -> Any:
    """A deep copy of a state record; a pickle round trip copies JSON-like data the
    same way as ``copy.deepcopy`` and is several times faster on a large plan."""

    try:
        return pickle.loads(pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL))
    except Exception:
        return copy.deepcopy(value)


# Collections only ever appended to with new records: a record is added without
# waiting for the collection's saved records to be read (see MigrationState.defer).
APPEND_ONLY = ("events",)


class _Collections(dict):
    """The state's collections; a collection still being read (deferred) is waited for
    on first access."""

    def __init__(self, owner: "MigrationState", *args: Any) -> None:
        super().__init__(*args)
        self._owner = owner

    def __getitem__(self, name: str) -> Dict[str, Dict[str, Any]]:
        if name in self._owner._pending:
            self._owner._resolve(name)
        return dict.__getitem__(self, name)

    def get(self, name: str, default: Any = None) -> Any:
        return self[name] if name in self else default


class MigrationState:
    """In-memory view of one migration's state.

    Collections map ``record_id`` to the latest revision of each record.
    :meth:`pending_records` returns what changed since the last save so stores
    can append only new revisions.
    """

    def __init__(self, document: Optional[Dict[str, Any]] = None):
        self.extra: Dict[str, Any] = {}
        self.upgraded_from: Optional[int] = None
        # Collections whose saved records are still being read: {name: future}.
        self._pending: Dict[str, Any] = {}
        self.on_resolve: Optional[Callable[[str], None]] = None
        self.collections: Dict[str, Dict[str, Dict[str, Any]]] = _Collections(
            self, {name: {} for name in COLLECTIONS}
        )
        self._dirty: Dict[str, set] = {name: set() for name in COLLECTIONS}
        # A change counter per collection keys the cache of filtered reads (one
        # snapshot's source objects are read by many steps of one action).
        self._versions: Dict[str, int] = {}
        self._filtered: Dict[Any, Any] = {}
        # Earlier revisions of updated records, per collection.
        self.superseded: Dict[str, List[Dict[str, Any]]] = {}
        if document is not None:
            self._load(document)

    # -- records ------------------------------------------------------------
    def put(self, collection: str, record: Dict[str, Any]) -> Dict[str, Any]:
        """Insert or update a record; a changed record gets a new revision."""

        if collection not in self.collections:
            raise KeyError(f"Unknown collection '{collection}'.")
        record_id = record.get("record_id")
        if not record_id:
            raise ValueError("A state record needs a 'record_id'.")
        try:
            blob = pickle.dumps(record, protocol=pickle.HIGHEST_PROTOCOL)
            record = pickle.loads(blob)
        except Exception:
            blob, record = None, copy.deepcopy(record)
        # Tenant IDs only as keys (AC-42.10); a plan operation keeps its op_hash. A
        # record whose bytes hold no tenant field or per-person subject has none.
        if blob is None or any(m in blob for m in _TENANT_MARKS):
            scrubbed = scrub_tenant_record(collection, record)
            if scrubbed is not None:
                record = scrubbed
        if collection in APPEND_ONLY and collection in self._pending:
            # A new record: added without waiting for the saved ones (merged later).
            current = dict.__getitem__(self.collections, collection).get(record_id)
        else:
            current = self.collections[collection].get(record_id)
        if current is not None:
            if canonical_json(_comparable(current)) == canonical_json(
                _comparable(record)
            ):
                return current
            record["revision"] = int(current.get("revision", 1)) + 1
            # Earlier revisions stay in the history (stores that rewrite a whole
            # document persist them; append-only stores already hold them).
            self.superseded.setdefault(collection, []).append(current)
        else:
            record["revision"] = int(record.get("revision") or 1)
        record["contract_version"] = CONTRACT_VERSION
        dict.__getitem__(self.collections, collection)[record_id] = record
        self._dirty[collection].add(record_id)
        self._changed(collection)
        return record

    def _changed(self, collection: str) -> None:
        versions = self.__dict__.setdefault("_versions", {})
        versions[collection] = versions.get(collection, 0) + 1

    def update(self, collection: str, record_id: str, **changes: Any) -> Dict[str, Any]:
        """Save a new revision of an existing record with ``changes`` applied."""

        current = self.collections[collection].get(record_id)
        if current is None:
            raise KeyError(f"No '{collection}' record '{record_id}'.")
        record = _copy(current)
        record.update(changes)
        return self.put(collection, record)

    def get(self, collection: str, record_id: str) -> Optional[Dict[str, Any]]:
        """The latest revision of a record. Treat it as read-only; use :meth:`update`."""

        return self.collections[collection].get(record_id)

    def records(self, collection: str, **filters: Any) -> List[Dict[str, Any]]:
        records = self.collections[collection]
        if not filters:
            return list(records.values())
        try:
            key = (collection, tuple(sorted(filters.items())))
            hash(key)
        except TypeError:
            key = None
        version = self.__dict__.setdefault("_versions", {}).get(collection, 0)
        cache = self.__dict__.setdefault("_filtered", {})
        if key is not None:
            found = cache.get(key)
            if found is not None and found[0] == version and found[1] == len(records):
                return list(found[2])
        result = [
            record
            for record in records.values()
            if all(record.get(k) == v for k, v in filters.items())
        ]
        if key is not None:
            if len(cache) > 64:
                cache.clear()
            cache[key] = (version, len(records), result)
            return list(result)
        return result

    @property
    def migration(self) -> Optional[Dict[str, Any]]:
        records = list(self.collections["migration"].values())
        return records[0] if records else None

    def pending_records(self) -> Dict[str, List[Dict[str, Any]]]:
        # This session's records only: a collection still being read is not waited for.
        return {
            name: [dict.__getitem__(self.collections, name)[rid] for rid in sorted(ids)]
            for name, ids in self._dirty.items()
            if ids
        }

    # -- deferred collections -----------------------------------------------------
    def defer(self, name: str, future: Any) -> None:
        """``future.result()`` gives the saved records of ``name``; they are merged
        on the collection's first access (records this session added are kept)."""

        self._pending[name] = future

    def pending_collections(self) -> List[str]:
        return sorted(self._pending)

    def resolve_all(self) -> None:
        for name in list(self._pending):
            self._resolve(name)

    def _resolve(self, name: str) -> None:
        from sempy_labs.migration._purview_to_fabric._timings import phase

        future = self._pending.get(name)
        if future is None:
            return
        with phase(f"state.wait.{name}"):
            records = interruptible_result(future)
        self._pending.pop(name, None)
        newer = [
            r for r in records if int(r.get("contract_version") or 1) > CONTRACT_VERSION
        ]
        if newer:
            raise StateCompatibilityError(
                f"The saved '{name}' records were written by a newer version of the "
                "tool (contract version "
                f"{max(int(r['contract_version']) for r in newer)})."
            )
        held = dict.__getitem__(self.collections, name)
        dirty = self._dirty[name]
        for record in records:
            record_id = record.get("record_id")
            if not record_id or record_id in dirty:
                continue
            current = held.get(record_id)
            if current is None or int(record.get("revision", 1)) > int(
                current.get("revision", 1)
            ):
                held[record_id] = record
        self._changed(name)
        if self.on_resolve is not None:
            self.on_resolve(name)

    def mark_saved(self) -> None:
        self._dirty = {name: set() for name in COLLECTIONS}

    def merge_from(self, document: Dict[str, Any]) -> int:
        """Adopt newer revisions saved by other sessions; return how many were adopted.

        Records changed in this session but not yet saved are kept. Records
        another session saved with a higher revision replace stale copies, so a
        session never acts on, or writes back, an outdated view (FR-14).
        """

        adopted = 0
        for name in COLLECTIONS:
            if name in LAZY_COLLECTIONS:
                continue  # read in pieces when needed, never adopted wholesale
            for record in document.get(name, []):
                record_id = record.get("record_id")
                if not record_id or record_id in self._dirty[name]:
                    continue
                current = self.collections[name].get(record_id)
                if current is None or int(record.get("revision", 1)) > int(
                    current.get("revision", 1)
                ):
                    self.collections[name][record_id] = record
                    self._changed(name)
                    adopted += 1
        return adopted

    def dirty_ids(self, collection: str) -> set:
        return set(self._dirty[collection])

    # -- snapshots ------------------------------------------------------------
    def snapshots(self) -> List[Dict[str, Any]]:
        return sorted(
            self.records("snapshots"), key=lambda s: s.get("started_at") or ""
        )

    def latest_snapshot(self, completed_only: bool = False) -> Optional[Dict[str, Any]]:
        snapshots = self.snapshots()
        if completed_only:
            snapshots = [
                s for s in snapshots if s.get("status") != SNAPSHOT_IN_PROGRESS
            ]
        return snapshots[-1] if snapshots else None

    # -- serialization ------------------------------------------------------
    def to_document(self) -> Dict[str, Any]:
        document = dict(self.extra)
        document.update(
            {
                "contract": CONTRACT_NAME,
                "contract_version": CONTRACT_VERSION,
            }
        )
        if self.upgraded_from is not None:
            document["upgraded_from"] = self.upgraded_from
        for name in COLLECTIONS:
            document[name] = [
                self.collections[name][rid] for rid in sorted(self.collections[name])
            ]
        if any(self.superseded.values()):
            document["superseded"] = {
                name: records for name, records in self.superseded.items() if records
            }
        return document

    def to_json(self) -> str:
        return json.dumps(self.to_document(), ensure_ascii=False, indent=1, default=str)

    def _load(self, document: Dict[str, Any]) -> None:
        document, upgraded_from = upgrade_document(document)
        self.upgraded_from = upgraded_from
        # Version 1 plans (operations inside the plan record) are converted whatever
        # the document's version says: a partly saved upgrade converts again.
        document, converted = split_inline_plans(document)
        for key, value in document.items():
            if key in COLLECTIONS:
                for record in value:
                    self.collections[key][record["record_id"]] = record
            elif key == "superseded" and isinstance(value, dict):
                self.superseded = {
                    name: list(records)
                    for name, records in value.items()
                    if isinstance(records, list)
                }
            elif key not in ("contract", "contract_version", "upgraded_from"):
                self.extra[key] = value
        for collection, record_id in converted:
            self._dirty[collection].add(record_id)

    def discard(self, collection: str, keep: Callable[[Dict[str, Any]], bool]) -> int:
        """Forget saved records ``keep`` rejects (they stay in the store); returns how many.

        Records not saved yet are always kept.
        """

        records = self.collections[collection]
        dropped = [
            rid
            for rid, record in records.items()
            if rid not in self._dirty[collection] and not keep(record)
        ]
        for rid in dropped:
            del records[rid]
        if dropped:
            self._changed(collection)
        return len(dropped)


def check_document(document: Any) -> int:
    """Validate a saved document's envelope and return its contract version.

    Raises
    ------
    StateCompatibilityError
        For an unknown, newer, invalid or corrupted contract (AC-43.4).
    """

    if not isinstance(document, dict):
        raise StateCompatibilityError(
            "The saved migration state is not a JSON object; it may be corrupted. "
            "Export the raw state for recovery before continuing."
        )
    if document.get("contract") != CONTRACT_NAME:
        raise StateCompatibilityError(
            f"The saved state is not a '{CONTRACT_NAME}' document "
            f"(found '{document.get('contract')}')."
        )
    version = document.get("contract_version")
    if not isinstance(version, int):
        raise StateCompatibilityError(
            "The saved state has no valid 'contract_version'."
        )
    if version > CONTRACT_VERSION:
        raise StateCompatibilityError(
            f"The saved state uses contract version {version}, which is newer than this "
            f"version of Semantic Link Labs supports ({CONTRACT_VERSION}). Upgrade "
            "semantic-link-labs; nothing was changed."
        )
    if version not in SUPPORTED_CONTRACT_VERSIONS and version not in _UPGRADES:
        raise StateCompatibilityError(
            f"Contract version {version} is no longer supported and has no upgrade path."
        )
    for name in COLLECTIONS:
        records = document.get(name, [])
        if not isinstance(records, list) or any(
            not isinstance(r, dict) or not r.get("record_id") for r in records
        ):
            raise StateCompatibilityError(
                f"The '{name}' collection of the saved state is invalid or corrupted."
            )
    return version


# version -> function(document) returning the document at version + 1.
# 1 -> 2 changes only where plan operations are kept; split_inline_plans moves
# them when the state is loaded, so the document itself needs no change here.
_UPGRADES: Dict[int, Callable[[Dict[str, Any]], Dict[str, Any]]] = {
    1: lambda document: document,
}


def upgrade_document(document: Any) -> Tuple[Dict[str, Any], Optional[int]]:
    """Return ``(document at CONTRACT_VERSION, original version or None)``.

    The input is never modified, so the original state stays recoverable
    (AC-43.3).
    """

    version = check_document(document)
    if version == CONTRACT_VERSION:
        return document, None
    upgraded = copy.deepcopy(document)
    while version < CONTRACT_VERSION:
        upgraded = _UPGRADES[version](upgraded)
        version += 1
        upgraded["contract_version"] = version
    return upgraded, int(document["contract_version"])


def iter_records(document: Dict[str, Any]) -> Iterable[Tuple[str, Dict[str, Any]]]:
    for name in COLLECTIONS:
        for record in document.get(name, []):
            yield name, record
