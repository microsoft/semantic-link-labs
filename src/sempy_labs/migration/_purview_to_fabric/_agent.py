"""Python API for working on a migration without the widget, for people and AI agents.

``purview_to_fabric_session`` opens the same migration the widget shows (the
state in the lakehouse) and offers everything *before* execution: inventory,
paged queries, plan explanations, review packets, comments, direct changes and
proposals for a person's review. Approving and executing are not part of this
API; they stay with a person in the widget.

The API runs as the signed-in identity. An AI agent using it acts as that
person, with that person's Fabric and Purview permissions: Fabric access
control decides what it can read and change. Leaving approve and execute out
of this API is a design guard, not a security boundary.
"""

import json
from typing import Any, Callable, Dict, Iterable, List, Optional
from uuid import UUID

from sempy._utils._log import log
from sempy_labs.migration._purview_to_fabric import _glance as glance
from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric import _proposals as proposals
from sempy_labs.migration._purview_to_fabric import _queues as queues
from sempy_labs.migration._purview_to_fabric._delegation import (
    TENANT_SCOPE,
    assignment_of,
    op_scope,
)
from sempy_labs.migration._purview_to_fabric._planning import Decisions
from sempy_labs.migration._purview_to_fabric._quiet import quiet_logs
from sempy_labs.migration._purview_to_fabric._redaction import redact

DEFAULT_LIMIT = 100
# Small collections re-read before planning, so decisions a person made in the
# tool (for example accepting or rejecting suggestions) are seen.
SHARED_COLLECTIONS = ["decisions", "approvals", "tasks", "proposals", "comments"]
MAX_LIMIT = 1000
PACKET_CHARS = 12000
GROUPINGS = ("workspace", "domain", "source", "phase", "kind")
VIEWS = (
    "objects",
    "assets",
    "operations",
    "matches",
    "proposals",
    "comments",
    "events",
    "destinations",
    "worklist",
    "object_map",
    "template",
    "closeout",
    "assessment",
    "policy",
    "policy_left",
    "explore",
)
# Plan > Explore's lenses (UX v3) and the grouping each reads.
EXPLORE_LENSES = {"source": "source", "destination": "workspace", "concept": "kind"}
_HUMAN_ONLY = (
    "approve",
    "approve_undo",
    "execute",
    "execute_undo",
    "accept",
    "accept_changes",
    "reject_changes",
    "accept_kept",
)

# Flattened, derived tables an agent (or a person) can query with SQL or Spark.
# They are rebuilt from the migration state and never read back by the tool.
READ_MODELS: Dict[str, Dict[str, str]] = {
    # One row per Purview asset: what it becomes in Fabric, where, and its curation.
    "object_map": dict(
        {"migration_id": "string", "snapshot_id": "string"},
        **{c: "string" for c in glance.OBJECT_MAP_COLUMNS},
        refreshed_at="string",
    ),
    "objects": {
        "migration_id": "string",
        "snapshot_id": "string",
        "object_key": "string",
        "experience": "string",
        "object_type": "string",
        "source_id": "string",
        "name": "string",
        "qualified_name": "string",
        "source_type": "string",
        "parent_key": "string",
        "source": "string",
        "disposition": "string",
        "destination": "string",
        "note": "string",
        "description": "string",
        "refreshed_at": "string",
    },
    "operations": {
        "migration_id": "string",
        "plan_id": "string",
        "plan_revision": "long",
        "op_id": "string",
        "kind": "string",
        "phase": "string",
        "title": "string",
        "status": "string",
        "disposition": "string",
        "included": "boolean",
        "approval": "string",
        "outcome": "string",
        "scope": "string",
        "source_label": "string",
        "destination_label": "string",
        "source_keys": "string",
        "depends_on": "string",
        "wave": "string",
        "priority": "string",
        "assigned_actor": "string",
        "assigned_scope": "string",
        "choice": "string",
        "choice_aspect": "string",
        "choices": "string",
        "editable": "boolean",
        "before_json": "string",
        "after_json": "string",
        "blockers": "string",
        "warnings": "string",
        "requires": "string",
        "drifted": "boolean",
        "fingerprint": "string",
        "comments": "long",
        "open_suggestions": "long",
        "refreshed_at": "string",
    },
    "coverage": {
        "migration_id": "string",
        "snapshot_id": "string",
        "section": "string",
        "name": "string",
        "disposition": "string",
        "count": "long",
        "destination": "string",
        "detail": "string",
        "refreshed_at": "string",
    },
    "proposals": {
        "migration_id": "string",
        "proposal_id": "string",
        "change_id": "string",
        "created_at": "string",
        "author": "string",
        "via": "string",
        "agent": "string",
        "model": "string",
        "title": "string",
        "rationale": "string",
        "intent": "string",
        "op_id": "string",
        "source_key": "string",
        "aspect": "string",
        "value_json": "string",
        "base_json": "string",
        "status": "string",
        "decided_by": "string",
        "decided_at": "string",
        "refreshed_at": "string",
    },
    "comments": {
        "migration_id": "string",
        "comment_id": "string",
        "subject": "string",
        "kind": "string",
        "text": "string",
        "author": "string",
        "via": "string",
        "agent": "string",
        "created_at": "string",
        "resolved_by": "string",
        "refreshed_at": "string",
    },
}


def _json(value: Any) -> Optional[str]:
    return None if value is None else json.dumps(value, default=str, ensure_ascii=False)


def _cast(row: Dict[str, Any], schema: Dict[str, str]) -> Dict[str, Any]:
    result = {}
    for name, kind in schema.items():
        value = row.get(name)
        if value is None:
            result[name] = None
        elif kind == "long":
            result[name] = int(value)
        elif kind == "boolean":
            result[name] = bool(value)
        else:
            result[name] = value if isinstance(value, str) else _json(value)
    return result


def _filtered(
    rows: Iterable[Dict[str, Any]],
    filters: Optional[Dict[str, Any]],
    search: Optional[str],
    fields: Iterable[str],
) -> List[Dict[str, Any]]:
    query = str(search or "").strip().casefold()
    fields = tuple(fields)
    result = []
    for row in rows:
        if filters and not all(
            (row.get(k) in v) if isinstance(v, (list, tuple, set)) else row.get(k) == v
            for k, v in filters.items()
        ):
            continue
        if query and not any(query in str(row.get(f) or "").casefold() for f in fields):
            continue
        result.append(row)
    return result


def _page(
    rows: List[Dict[str, Any]], offset: int, limit: int, columns=None
) -> Dict[str, Any]:
    limit = max(1, min(int(limit or DEFAULT_LIMIT), MAX_LIMIT))
    offset = max(0, int(offset or 0))
    page = rows[offset : offset + limit]  # noqa: E203
    if columns:
        page = [{c: r.get(c) for c in columns} for r in page]
    following = offset + len(page)
    return {
        "rows": json.loads(json.dumps(page, default=str)),
        "total": len(rows),
        "offset": offset,
        "limit": limit,
        "next_offset": following if following < len(rows) else None,
    }


def _compact(op: Dict[str, Any]) -> Dict[str, Any]:
    """An operation in a few hundred characters, for review packets."""

    assignment = assignment_of(op)
    result = {
        "op_id": op["op_id"],
        "kind": op.get("kind"),
        "title": op.get("title"),
        "status": op.get("status"),
        "included": op.get("included"),
    }
    if op.get("choice_aspect") and op.get("choices"):
        result["choice"] = {
            "aspect": op["choice_aspect"],
            "current": op.get("choice"),
            "values": [c["value"] for c in op["choices"]][:10],
        }
    if op.get("blockers"):
        result["blockers"] = [str(b)[:240] for b in op["blockers"][:2]]
    for key in ("wave", "drifted"):
        if op.get(key):
            result[key] = op[key]
    if isinstance(op.get("priority"), dict):
        result["priority"] = op["priority"].get("level")
    if assignment.get("actor") or assignment.get("scope"):
        result["assigned"] = assignment.get("actor") or assignment.get("scope")
    return result


def explain_operation(
    session: Any, ctx: proposals.PlanContext, row: Dict[str, Any]
) -> Dict[str, Any]:
    """Everything about one operation (see :meth:`PurviewToFabricSession.explain`)."""

    op_id = row["op_id"]
    op = ctx.ops[op_id]
    state = session.state
    snapshot = state.latest_snapshot()
    objects = []
    for key in (op.get("source_keys") or [])[:20]:
        record = (
            state.get("source_objects", f"{snapshot['snapshot_id']}|{key}")
            if snapshot
            else None
        )
        if record:
            payload = record.get("payload") or {}
            description = payload.get("description") or (
                payload.get("attributes") or {}
            ).get("description")
            objects.append(
                {
                    k: record.get(k)
                    for k in (
                        "object_key",
                        "object_type",
                        "name",
                        "qualified_name",
                        "source_type",
                    )
                }
                | {
                    "description": (
                        redact(str(description)[:1000])[0] if description else None
                    )
                }
            )
    decisions = Decisions(state)
    history = []
    for record in state.records("decisions"):
        if record.get("source_key") not in (op_id, op.get("base_op")):
            continue
        provenance = record.get("provenance") or {}
        history.append(
            {
                "aspect": record.get("choice"),
                "value": (record.get("destination") or {}).get("value"),
                "actor": provenance.get("actor"),
                "at": provenance.get("decided_at"),
                "reason": provenance.get("reason"),
                "via": provenance.get("via"),
                "suggested": provenance.get("suggested"),
            }
        )
    history.sort(key=lambda h: h.get("at") or "")
    depends = [
        {
            "op_id": d,
            "title": (ctx.ops.get(d) or {}).get("title"),
            "status": (ctx.ops.get(d) or {}).get("status"),
        }
        for d in op.get("depends_on") or []
    ]
    result = {
        "operation": row
        | {
            k: op.get(k)
            for k in (
                "choices",
                "inputs",
                "checklist",
                "disclosures",
                "destination",
                "source_keys",
            )
        },
        "source_objects": objects,
        "depends_on": depends,
        "dependents": sum(
            1 for o in ctx.ops.values() if op_id in (o.get("depends_on") or [])
        ),
        "decisions": history,
        "conflicts": [
            aspect
            for (subject, aspect) in decisions.conflicts
            if subject in (op_id, op.get("base_op"))
        ],
        "comments": [
            proposals.comment_view(c)
            for c in proposals.comments_by_subject(state).get(op_id) or []
        ],
        "open_suggestions": [
            {
                "proposal_id": p["proposal_id"],
                "change_id": c["change_id"],
                "intent": c["intent"],
                "value": c.get("value"),
            }
            for p, c in proposals.open_changes(state)
            if c.get("op_id") == op_id
        ],
        "allowed": proposals.allowed_intents(op, ctx),
    }
    return json.loads(json.dumps(result, default=str))


class PurviewToFabricSession:
    """A migration opened from Python (see :func:`purview_to_fabric_session`).

    Every result is plain JSON-serializable data. Lists are paged
    (``rows``, ``total``, ``offset``, ``limit``, ``next_offset``) so 100k+
    objects never need to be loaded at once by the caller. Errors to expect:
    ``session.ProposalError`` (with ``reasons``) and ``session.BlockedError``.
    """

    ProposalError = proposals.ProposalError
    BlockedError = None  # set below, to avoid importing the engine at import time

    def __init__(
        self,
        session: Any,
        agent: Optional[str] = None,
        model: Optional[str] = None,
        around: Optional[Callable[[Callable[[], Any]], Any]] = None,
    ):
        self._session = session
        provenance = {"via": "agent" if agent else "python"}
        if agent:
            provenance["agent"] = str(agent)[:100]
        if model:
            provenance["model"] = str(model)[:100]
        session.provenance = provenance
        session.connect_hint = (
            "Call connect() on this session first (it was opened with connect=False; "
            "purview_to_fabric_session(..., connect=True) connects right away). "
            "Connecting opens the saved migration and needs no Purview access."
        )
        session.purview_hint = (
            "A notebook's own identity cannot get Purview tokens: open the session with "
            "purview_auth='device_code' or purview_credential= (a credential with "
            "Purview read access, for example a service principal's), or ask someone "
            "with Purview read access to run it."
        )
        self._around = around or (lambda call: call())
        self._ctx: Optional[proposals.PlanContext] = None
        # The latest saved plan, read back for queries when nothing was planned here.
        self._saved_ctx: Optional[proposals.PlanContext] = None
        self._objects: Optional[List[Dict[str, Any]]] = None

    def __getattr__(self, name: str):
        if name in _HUMAN_ONLY:
            raise AttributeError(
                f"'{name}' is not part of this API: approving, executing and accepting "
                "suggestions stay with a person in the purview_to_fabric() tool. Use "
                "propose() and request_review() to hand changes over for review."
            )
        raise AttributeError(name)

    def _run(self, call: Callable[[], Any]) -> Any:
        return self._around(call)

    # -- connection and inventory --------------------------------------------
    @property
    def connection(self) -> Dict[str, Any]:
        """The connection summary (tenant, account, actor, migration ID)."""

        return json.loads(json.dumps(self._session.connection, default=str))

    @property
    def provenance(self) -> Dict[str, Any]:
        """What this session declares about itself on every record it writes."""

        return dict(self._session.provenance or {})

    def connect(self) -> Dict[str, Any]:
        """Connect (again) and open the migration; returns the connection summary."""

        self._ctx, self._saved_ctx, self._objects = None, None, None
        return self._run(self._session.connect) and self.connection

    def scrub_tenant_ids(self, apply: bool = False) -> Dict[str, Any]:
        """Remove tenant IDs that earlier releases kept in clear from the saved
        history (an opt-in admin step, AC-42.10). By default a dry run that counts
        the rows per collection; ``apply=True`` rewrites them in place under the
        migration's exclusive lease. It never vacuums: older Delta versions keep the
        earlier rows until the tables are vacuumed under your retention policy.
        Rewriting is a person's step: a session opened for an AI agent can only
        count."""

        if apply and (self._session.provenance or {}).get("agent"):
            raise PermissionError(
                "Rewriting the saved state is a person's step; an AI agent session can "
                "only run the dry run (apply=False)."
            )
        result = self._run(lambda: self._session.scrub_tenant_ids(apply=apply))
        if apply:
            self._ctx, self._saved_ctx = None, None
        return result

    def inventory(
        self, resume: bool = True, refresh_read_models: bool = False
    ) -> Dict[str, Any]:
        """Read Purview into a new snapshot (or continue an interrupted one).

        Nothing is written to Purview or Fabric. Returns a summary; use
        :meth:`query` for the objects.
        """

        self._session._require_source("The inventory")
        self._run(lambda: self._session.inventory(resume=resume))
        self._ctx, self._saved_ctx, self._objects = None, None, None
        if refresh_read_models:
            self.refresh_read_models(plan=False)
        return self.status()

    def status(self) -> Dict[str, Any]:
        """The latest snapshot, its scopes, coverage totals, plan and open reviews."""

        session = self._session
        state = proposals.refresh_reviews(session)
        snapshot = state.latest_snapshot()
        result: Dict[str, Any] = {"connection": self.connection, "snapshot": None}
        if snapshot is not None:
            result["snapshot"] = {
                k: snapshot.get(k)
                for k in (
                    "snapshot_id",
                    "status",
                    "started_at",
                    "completed_at",
                    "actor",
                    "counts",
                )
            }
            result["scopes"] = [
                {
                    k: e.get(k)
                    for k in ("experience", "entity", "status", "row_count", "detail")
                }
                for e in state.records(
                    "extractions", snapshot_id=snapshot["snapshot_id"]
                )
            ]
            coverage = self.coverage()
            result["coverage"] = {
                k: coverage.get(k)
                for k in (
                    "total_objects",
                    "by_disposition",
                    "percentages",
                    "visibility",
                )
            }
        latest = session.latest_plan()
        result["plan"] = (
            {"plan_id": latest["plan_id"], "revision": latest["revision"]}
            if latest
            else None
        )
        result["open_suggestions"] = len(proposals.open_changes(state))
        result["open_review_requests"] = len(proposals.open_review_requests(state))
        return json.loads(json.dumps(result, default=str))

    def coverage(self) -> Dict[str, Any]:
        """Coverage of the latest snapshot without the per-asset list (see ``query("assets")``)."""

        coverage = self._run(self._session.coverage) or {}
        coverage = dict(coverage)
        coverage["assets_total"] = len(coverage.pop("assets", []) or [])
        return json.loads(json.dumps(coverage, default=str))

    # -- plan --------------------------------------------------------------------
    def _adopt(self, names: List[str]) -> None:
        """Adopt what people and other sessions saved since this session loaded."""

        state = self._session._require_connected()
        try:
            saved = self._run(
                lambda: self._session.store.load_collections(
                    state.migration["migration_id"], names
                )
            )
            if saved:
                state.merge_from(saved)
        except Exception:
            pass

    def _fresh_context(
        self, changes: Optional[List[Any]] = None
    ) -> proposals.PlanContext:
        """The plan to check changes against: the last one built in this session, after
        adopting others' decisions (planning again takes minutes on large estates; a
        person accepting a suggestion checks it against the current plan anyway).

        Without a plan of this session, the saved plan serves when it still describes
        the current inventory and decisions; only asset matches (``match`` intents) need
        a new plan, since a saved plan does not hold them.
        """

        if self._ctx is None:
            if any(
                isinstance(c, dict) and c.get("intent") == "match"
                for c in changes or []
            ):
                return self._context(refresh=True)
            if self._saved_ctx is not None:
                self._adopt(SHARED_COLLECTIONS)
                self._saved_ctx._decisions = None
                return self._saved_ctx
            return self._read_context()
        self._adopt(SHARED_COLLECTIONS)
        self._ctx._decisions = None
        return self._ctx

    def _context(self, refresh: bool = False) -> proposals.PlanContext:
        if self._ctx is None or refresh:
            self._adopt(SHARED_COLLECTIONS)
            plan = self._run(self._session.plan)
            self._ctx = proposals.PlanContext(self._session, plan)
            self._saved_ctx = None
        return self._ctx

    def _read_context(self) -> proposals.PlanContext:
        """The plan queries read: the one built in this session, else the latest saved
        plan when it still describes the current inventory and decisions (read back
        from the state without planning or reading Fabric), else a new plan."""

        if self._ctx is not None:
            return self._ctx
        if self._saved_ctx is None:
            self._adopt(SHARED_COLLECTIONS)
            plan = self._run(self._session.saved_plan)
            if plan is None:
                return self._context()
            self._saved_ctx = proposals.PlanContext(self._session, plan)
        return self._saved_ctx

    def operations(self, op_ids: List[str]) -> Dict[str, Any]:
        """Some operations of the latest saved plan, exactly as saved, read in pieces.

        Only the rows of these operations are read from the state; the whole plan is
        neither loaded nor built. Use it to inspect operations found with
        :meth:`query` (``fingerprint``, ``before``/``after``, ``depends_on``,
        ``blockers``). Source text in them is untrusted data.

        Parameters
        ----------
        op_ids : list[str]
            At most 1000 operation IDs.

        Returns
        -------
        dict
            ``plan_id``, ``revision``, ``operations`` (``{op_id: operation}``) and
            ``missing``: requested IDs that are not in the plan.
        """

        op_ids = [str(o) for o in op_ids]
        if len(op_ids) > MAX_LIMIT:
            raise ValueError(f"Ask for at most {MAX_LIMIT} operations at a time.")
        session = self._session
        session._require_connected()
        latest = session.latest_plan()
        found = self._run(lambda: session.saved_operations(op_ids)) if latest else {}
        return json.loads(
            json.dumps(
                {
                    "plan_id": (latest or {}).get("plan_id"),
                    "revision": (latest or {}).get("revision"),
                    "operations": {k: redact(v)[0] for k, v in found.items()},
                    "missing": [o for o in op_ids if o not in found],
                },
                default=str,
            )
        )

    def plan(
        self, refresh: bool = True, refresh_read_models: bool = False
    ) -> Dict[str, Any]:
        """Build the plan from the latest inventory (reads Fabric, changes nothing).

        Returns a summary: revision, counts by status, kind and phase, and how
        many operations need a decision. Use :meth:`query` for the operations.
        """

        from sempy_labs.migration._purview_to_fabric._widget import (
            _operation_rows,
            plan_stats,
        )

        ctx = self._context(refresh=refresh)
        plan = ctx.plan
        rows = _operation_rows(
            plan["operations"],
            ctx.tasks,
            plan.get("approved") or {},
            plan.get("approved_now") or {},
        )
        by: Dict[str, Dict[str, int]] = {"status": {}, "kind": {}}
        for row in rows:
            for key in by:
                by[key][row.get(key) or ""] = by[key].get(row.get(key) or "", 0) + 1
        if refresh_read_models:
            self.refresh_read_models()
        return json.loads(
            json.dumps(
                {
                    "plan_id": plan["plan_id"],
                    "revision": plan["revision"],
                    "stats": plan_stats(rows),
                    "by_status": by["status"],
                    "by_kind": by["kind"],
                    "needs_decision": by["status"].get("needs_decision", 0),
                    "conflicts": len(Decisions(self._session.state).conflicts),
                    "deferred": plan.get("deferred") or [],
                    "source_freshness": plan.get("source_freshness"),
                    "open_suggestions": len(
                        proposals.open_changes(self._session.state)
                    ),
                },
                default=str,
            )
        )

    def _operation_rows(self) -> List[Dict[str, Any]]:
        from sempy_labs.migration._purview_to_fabric._widget import _operation_rows

        ctx = self._read_context()
        plan = ctx.plan
        rows = _operation_rows(
            plan["operations"],
            ctx.tasks,
            plan.get("approved") or {},
            plan.get("approved_now") or {},
        )
        comments = proposals.comments_by_subject(self._session.state)
        open_by_op: Dict[str, int] = {}
        for _, change in proposals.open_changes(self._session.state):
            if change.get("op_id"):
                open_by_op[change["op_id"]] = open_by_op.get(change["op_id"], 0) + 1
        assets = {
            a["object_key"]: a
            for a in (self._session.coverage() or {}).get("assets") or []
        }
        queues.enrich(rows, ctx.ops, ctx.decisions, assets, open_by_op)
        for row in rows:
            row["comments"] = len(comments.get(row["op_id"]) or [])
            row["open_suggestions"] = open_by_op.get(row["op_id"], 0)
        return rows

    def explain(self, op_id: str) -> Dict[str, Any]:
        """Everything about one operation: why it has its status, its source objects,
        dependencies, decision history, comments, open suggestions and what can be
        changed (``allowed``)."""

        ctx = self._read_context()
        op = ctx.ops.get(op_id)
        if op is None:
            raise KeyError(
                f"No operation {op_id!r} in plan revision {ctx.plan.get('revision')}."
            )
        row = next(r for r in self._operation_rows() if r["op_id"] == op_id)
        return explain_operation(self._session, ctx, row)

    # -- queries --------------------------------------------------------------------
    def _object_rows(self) -> List[Dict[str, Any]]:
        if self._objects is None:
            state = self._session._require_connected()
            snapshot = state.latest_snapshot()
            if snapshot is None:
                return []
            coverage = self._session.coverage() or {}
            outcomes = {a["object_key"]: a for a in coverage.get("assets") or []}
            rows = []
            for record in state.records(
                "source_objects", snapshot_id=snapshot["snapshot_id"]
            ):
                outcome = outcomes.get(record["object_key"]) or {}
                payload = record.get("payload") or {}
                description = payload.get("description") or (
                    payload.get("attributes") or {}
                ).get("description")
                rows.append(
                    {
                        "snapshot_id": record["snapshot_id"],
                        **{
                            k: record.get(k)
                            for k in (
                                "object_key",
                                "experience",
                                "object_type",
                                "source_id",
                                "name",
                                "qualified_name",
                                "source_type",
                                "parent_key",
                            )
                        },
                        "source": outcome.get("source"),
                        "disposition": outcome.get("disposition"),
                        "destination": outcome.get("destination"),
                        "note": outcome.get("note"),
                        "description": (
                            redact(str(description)[:2000])[0] if description else None
                        ),
                    }
                )
            rows.sort(
                key=lambda r: (
                    r.get("object_type") or "",
                    r.get("name") or "",
                    r["object_key"],
                )
            )
            self._objects = rows
        return self._objects

    def query(
        self,
        view: str,
        filters: Optional[Dict[str, Any]] = None,
        search: Optional[str] = None,
        offset: int = 0,
        limit: int = DEFAULT_LIMIT,
        columns: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Query one page of a view of the migration.

        Parameters
        ----------
        view : str
            ``objects`` (every inventoried object), ``assets`` (technical assets
            with their coverage outcome), ``operations`` (the plan), ``matches``
            (asset-to-Fabric-item matching), ``proposals`` (suggested changes),
            ``comments``, ``events``, ``object_map`` (each Purview asset with what it
            becomes in Fabric, where it lands and what happens to its curation),
            ``closeout`` (every populated source field with its closeout outcome;
            generating it re-reads Fabric and writes nothing), ``assessment`` (the
            read-only assessment: reconciliation, coverage and effort counts) or
            ``policy`` (the adopted policy's rules, each with its outcome and reach)
            or ``policy_left`` (why decisions are left, each reason with the rule
            that would clear it) or ``explore`` (Plan > Explore's lens tree: one
            row per node with its changes, open decisions, ready and handed-off
            counts and ``op_ids``; filter ``{"lens": "source" | "destination" |
            "concept"}``, default source).
        filters : dict, default=None
            ``{column: value}`` equality filters; a list value matches any of its
            values, e.g. ``{"status": ["needs_decision", "blocked"]}``.
        search : str, default=None
            Case-insensitive text searched in names, titles and qualified names.
        offset, limit : int
            The page; ``limit`` is at most 1000. ``next_offset`` is None on the
            last page.
        columns : list[str], default=None
            Return only these columns.
        """

        if view not in VIEWS:
            raise ValueError(f"Unknown view {view!r}; use one of {', '.join(VIEWS)}.")
        state = self._session._require_connected()
        if view in ("proposals", "comments"):
            state = proposals.refresh_reviews(self._session)
        if view == "objects":
            rows, fields = self._object_rows(), ("name", "qualified_name", "object_key")
        elif view == "assets":
            rows = [r for r in self._object_rows() if r.get("disposition")]
            fields = ("name", "qualified_name", "source")
        elif view == "operations":
            rows = self._operation_rows()
            fields = ("title", "source_label", "destination_label", "op_id")
        elif view == "matches":
            rows = [
                {
                    k: m.get(k)
                    for k in (
                        "source_key",
                        "name",
                        "qualified_name",
                        "source",
                        "status",
                        "basis",
                        "detail",
                        "candidates",
                    )
                }
                | {
                    "item": m.get("item")
                    and {
                        k: m["item"].get(k)
                        for k in ("id", "displayName", "type", "workspaceId")
                    }
                }
                for m in self._context().plan.get("matches") or []
                if m.get("status") != "not_applicable"
            ]
            fields = ("name", "qualified_name", "source")
        elif view == "destinations":
            rows = self._destination_rows()
            fields = ("group", "label")
        elif view == "worklist":
            rows = self._worklist_rows()
            fields = ("kind", "source", "account")
        elif view == "template":
            rows = self._template_rows()
            fields = ("name", "kind")
        elif view == "policy":
            # The adopted policy's rules with their reach (FR-92); agents read it and
            # can propose a rule with the intent 'policy_rule' (AC-56.11).
            from sempy_labs.migration._purview_to_fabric import _policy as policy_rules

            compiled = self._session.policy()
            rows = (
                [
                    dict(r, profile=compiled.ref)
                    for r in policy_rules.rules_view(
                        compiled, self._session.policy_evaluation()
                    )
                ]
                if compiled
                else []
            )
            fields = ("title", "id", "outcome")
        elif view == "policy_left":
            # FR-94: what is left, by reason, with the rule that would clear it.
            summary = self._run(
                lambda: (
                    self._session.policy_summary()
                    if self._session.policy() is not None
                    else {}
                )
            )
            counts = summary.get("counts") or {}
            rows = [
                {
                    "code": r["code"],
                    "reason": r["text"],
                    "decisions": r["decisions"],
                    "operations": r["ops"],
                    "rule": r.get("rule"),
                    "suggested": (r.get("suggest") or {}).get("rule")
                    or (r.get("suggest") or {}).get("edit"),
                }
                for r in counts.get("reasons") or []
            ]
            fields = ("reason", "code")
        elif view == "explore":
            filters = dict(filters or {})
            lens = str(filters.pop("lens", None) or "source")
            if lens not in EXPLORE_LENSES:
                raise ValueError(f"'lens' must be one of {', '.join(EXPLORE_LENSES)}.")
            rows = self._explore_rows(lens)
            fields = ("node", "label")
        elif view == "object_map":
            rows = self._object_map_rows()
            fields = ("name", "collection", "location_path", "object_key")
        elif view == "closeout":
            closeout = self._run(self._session.closeout)
            rows = [
                {
                    k: r.get(k)
                    for k in ("source_key", "name", "field", "outcome", "note")
                }
                | {"fingerprint": closeout["fingerprint"]}
                for r in closeout["rows"]
            ]
            fields = ("name", "source_key", "note")
        elif view == "assessment":
            rows = _assessment_rows(self._run(self._session.assessment))
            fields = ("section", "item")
        elif view == "proposals":
            rows = self._proposal_rows()
            fields = ("title", "rationale", "op_id", "source_key")
        elif view == "comments":
            rows = [
                proposals.comment_view(c)
                for c in sorted(
                    state.records("comments"), key=lambda c: c.get("created_at") or ""
                )
            ]
            fields = ("text", "subject")
        else:
            rows = [
                {k: e.get(k) for k in ("at", "kind", "actor", "properties")}
                for e in sorted(
                    state.records("events"),
                    key=lambda e: e.get("at") or "",
                    reverse=True,
                )
            ]
            fields = ("kind", "actor")
        return _page(_filtered(rows, filters, search, fields), offset, limit, columns)

    def _explore_rows(self, lens: str) -> List[Dict[str, Any]]:
        """Plan > Explore's tree for a lens: one row per node, largest first."""

        ctx = self._read_context()
        handed = {
            o
            for c in proposals.asks(self._session.state)
            if (c.get("ask") or {}).get("mode") == "run" and not c.get("resolved_by")
            for o in (c.get("ask") or {}).get("op_ids") or []
        }
        out = []
        for (key, name), ops in self._groups(EXPLORE_LENSES[lens], ctx).items():
            ids = [o["op_id"] for o in ops]
            out.append(
                {
                    "lens": lens,
                    "node": key,
                    "label": name,
                    "changes": len(ops),
                    "open": sum(1 for o in ops if o.get("status") == "needs_decision"),
                    "ready": sum(1 for o in ops if o.get("status") == "ready"),
                    "handed": sum(1 for o in ids if o in handed),
                    "op_ids": ids,
                }
            )
        return sorted(out, key=lambda r: -r["changes"])

    def _destination_rows(self) -> List[Dict[str, Any]]:
        """One row per source group: items, open items, and the destination recorded for it."""

        from sempy_labs.migration._purview_to_fabric import _destinations as dest

        ctx = self._read_context()
        groups: Dict[str, Dict[str, Any]] = {}
        for op in ctx.ops.values():
            gid = op.get("destination_group")
            if not gid:
                continue
            g = groups.setdefault(
                gid,
                {
                    "group": gid,
                    "label": op.get("destination_group_label")
                    or gid.replace("|", " \u00b7 "),
                    "items": 0,
                    "open": 0,
                    "resolved_by": {},
                },
            )
            g["items"] += 1
            g["open"] += op.get("status") == "needs_decision"
            how = op.get("destination_source") or "default"
            g["resolved_by"][how] = g["resolved_by"].get(how, 0) + 1
        decisions = Decisions(self._session.state)
        for gid, g in groups.items():
            value = dest.entry(decisions, gid)
            g["destination"] = dest.summarize(value) if value else None
        return sorted(groups.values(), key=lambda g: -g["items"])

    def _object_map_rows(self) -> List[Dict[str, Any]]:
        """Each Purview asset with what it becomes in Fabric, where, and its curation."""

        state = self._session._require_connected()
        snapshot = state.latest_snapshot()
        if snapshot is None:
            return []
        sid = snapshot["snapshot_id"]
        index = glance.CurationIndex(
            state.records("source_objects", snapshot_id=sid),
            state.records("relationships", snapshot_id=sid),
        )
        try:
            index.label_names = {
                str(lab["id"]).lower(): lab.get("name") or lab["id"]
                for lab in self._session.fabric.list_labels() or []
            }
        except Exception:
            pass
        sources = {r["object_key"]: r.get("source") for r in self._object_rows()}
        try:
            ctx = self._read_context()
            operations, decisions = list(ctx.ops.values()), ctx.decisions
        except Exception:
            operations, decisions = [], None
        rows = glance.object_map(index, operations, decisions, sources)
        for row in rows:
            row["snapshot_id"] = sid
        return rows

    def _template_rows(self) -> List[Dict[str, Any]]:
        """The target architecture template (its fields, defaults marked) and what
        each governance domain becomes under it (AC-86.6)."""

        from sempy_labs.migration._purview_to_fabric import _template as template

        ctx = self._context()
        current = template.Template.of(ctx.decisions)
        rows = [dict(f, name=f["key"]) for f in current.view()["fields"]]
        for entry in template.domain_entries(list(ctx.ops.values())):
            rows.append(dict(entry, kind="domain"))
        return rows

    def _worklist_rows(self) -> List[Dict[str, Any]]:
        """The decisions left: open operations grouped by kind and source."""

        groups: Dict[Any, Dict[str, Any]] = {}
        for row in self._operation_rows():
            if row.get("queue") != "needs":
                continue
            key = (row.get("kind"), row.get("source"), row.get("account"))
            g = groups.setdefault(
                key,
                {
                    "kind": key[0],
                    "source": key[1],
                    "account": key[2],
                    "items": 0,
                    "example": row.get("title"),
                    "group": row.get("destination_group"),
                },
            )
            g["items"] += 1
        return sorted(groups.values(), key=lambda g: -g["items"])

    def _proposal_rows(self) -> List[Dict[str, Any]]:
        rows = []
        for proposal in sorted(
            self._session.state.records("proposals"),
            key=lambda p: p.get("created_at") or "",
        ):
            provenance = proposal.get("provenance") or {}
            for change in proposal.get("changes") or []:
                rows.append(
                    {
                        "proposal_id": proposal["proposal_id"],
                        "change_id": change["change_id"],
                        "created_at": proposal.get("created_at"),
                        "author": proposal.get("author"),
                        "via": provenance.get("via"),
                        "agent": provenance.get("agent"),
                        "model": provenance.get("model"),
                        "title": proposal.get("title"),
                        "rationale": change.get("rationale")
                        or proposal.get("rationale"),
                        "intent": change.get("intent"),
                        "op_id": change.get("op_id"),
                        "source_key": change.get("source_key"),
                        "aspect": change.get("aspect"),
                        "value": change.get("value"),
                        "base": change.get("base"),
                        "status": change.get("status"),
                        "decided_by": change.get("decided_by"),
                        "decided_at": change.get("decided_at"),
                        "decision_note": change.get("decision_note"),
                    }
                )
        return rows

    def people(self) -> Dict[str, Any]:
        """People with a role on the migration workspace (who work can be assigned to)."""

        return json.loads(json.dumps(self._run(self._session.people), default=str))

    # -- review packets ----------------------------------------------------------------
    def review_packets(
        self,
        by: str = "workspace",
        max_chars: int = PACKET_CHARS,
        offset: int = 0,
        limit: int = 10,
    ) -> Dict[str, Any]:
        """The plan in review-sized packets, grouped by ``workspace``, ``domain``,
        ``source``, ``phase`` or ``kind``.

        Each packet (at most ``max_chars`` of JSON) has counts by status and kind,
        the operations that need a decision, conflicts (concurrent decisions,
        drift, changed approvals, competing suggestions), and the remaining
        operations in compact form. A large group is split into parts. Asset
        matches that need a choice come in their own ``matching`` packets.
        """

        if by not in GROUPINGS:
            raise ValueError(f"'by' must be one of {', '.join(GROUPINGS)}.")
        max_chars = max(2000, int(max_chars))
        ctx = self._context()
        rows = {r["op_id"]: r for r in self._operation_rows()}
        groups = self._groups(by, ctx)
        decisions = Decisions(self._session.state)
        conflicted = {subject for subject, _ in decisions.conflicts}
        competing: Dict[str, int] = {}
        for _, change in proposals.open_changes(self._session.state):
            if change.get("op_id"):
                competing[change["op_id"]] = competing.get(change["op_id"], 0) + 1
        packets: List[Dict[str, Any]] = []
        for (key, label), ops in sorted(
            groups.items(), key=lambda g: str(g[0][1]).casefold()
        ):
            counts: Dict[str, int] = {}
            kinds: Dict[str, int] = {}
            needs, conflicts, rest = [], [], []
            for op in ops:
                row = rows.get(op["op_id"]) or {}
                counts[op.get("status")] = counts.get(op.get("status"), 0) + 1
                kinds[op.get("kind")] = kinds.get(op.get("kind"), 0) + 1
                entry = _compact(op)
                if row.get("approval"):
                    entry["approval"] = row["approval"]
                if competing.get(op["op_id"]):
                    entry["open_suggestions"] = competing[op["op_id"]]
                problems = []
                if op["op_id"] in conflicted or op.get("base_op") in conflicted:
                    problems.append("concurrent decisions disagree")
                if op.get("drifted"):
                    problems.append("changed in Fabric after the migration")
                if row.get("approval") == "stale":
                    problems.append("changed since it was approved")
                if competing.get(op["op_id"], 0) > 1:
                    problems.append("several open suggestions")
                if problems:
                    conflicts.append(dict(entry, conflict="; ".join(problems)))
                elif op.get("status") == "needs_decision":
                    needs.append(entry)
                else:
                    rest.append(entry)
            header = {
                "group_by": by,
                "key": key,
                "label": label,
                "operations_total": len(ops),
                "by_status": counts,
                "by_kind": kinds,
            }
            packets.extend(self._split(header, needs, conflicts, rest, max_chars))
        attention = [
            {
                k: m.get(k)
                for k in ("source_key", "name", "qualified_name", "status", "detail")
            }
            | {
                "candidates": [
                    {k: c.get(k) for k in ("workspace_id", "item_id", "name", "type")}
                    for c in (m.get("candidates") or [])[:5]
                ]
            }
            for m in ctx.plan.get("matches") or []
            if m.get("status") in ("candidate", "ambiguous", "unresolved")
        ]
        if attention:
            header = {
                "group_by": "matching",
                "key": "matching",
                "label": "Asset matches that need a choice",
                "operations_total": 0,
            }
            packets.extend(
                self._split(header, attention, [], [], max_chars, field="matches")
            )
        result = _page(packets, offset, limit)
        result["plan_revision"] = ctx.plan.get("revision")
        return result

    @staticmethod
    def _split(header, needs, conflicts, rest, max_chars, field="needs_decision"):
        parts: List[Dict[str, Any]] = []
        current = dict(header, **{field: [], "conflicts": [], "operations": []})

        def size(packet):
            return len(json.dumps(packet, default=str))

        for name, items in (
            (field, needs),
            ("conflicts", conflicts),
            ("operations", rest),
        ):
            for item in items:
                current[name].append(item)
                if (
                    size(current) > max_chars - 200
                    and sum(len(current[n]) for n in (field, "conflicts", "operations"))
                    > 1
                ):
                    current[name].pop()
                    parts.append(current)
                    current = dict(
                        header, **{field: [], "conflicts": [], "operations": []}
                    )
                    current[name].append(item)
        parts.append(current)
        for number, part in enumerate(parts, start=1):
            part["part"], part["parts"] = number, len(parts)
            part["packet_id"] = f"{header['group_by']}:{header['key']}:{number}"
        return parts

    def _groups(self, by: str, ctx: proposals.PlanContext):

        groups: Dict[Any, List[Dict[str, Any]]] = {}
        names: Dict[str, str] = {}
        domains: Dict[str, str] = {}
        sources: Dict[str, str] = {}
        if by in ("workspace", "domain"):
            for op in ctx.ops.values():
                destination = op.get("destination") or {}
                if op.get("kind") == "assign_workspace_domain" and destination.get(
                    "workspace_id"
                ):
                    after = op.get("after") or {}
                    domains[destination["workspace_id"]] = str(
                        after.get("domain") or ""
                    )
        if by == "source":
            sources = {
                r["object_key"]: r.get("source")
                for r in self._object_rows()
                if r.get("source")
            }
        for op in ctx.ops.values():
            scope = op_scope(op)
            if by == "workspace":
                if scope not in names:
                    names[scope] = (
                        "Tenant-wide definitions"
                        if scope == TENANT_SCOPE
                        else self._workspace_name(scope)
                    )
                key = (scope or "none", names[scope] or "No workspace")
            elif by == "domain":
                if op["op_id"].startswith("domain|"):
                    name = (op.get("after") or {}).get("name") or op.get("title")
                else:
                    name = domains.get(scope) or "No domain planned"
                key = (name, name)
            elif by == "source":
                labels = sorted(
                    {sources[k] for k in op.get("source_keys") or [] if k in sources}
                )
                name = labels[0] if labels else "Definitions and other metadata"
                key = (name, name)
            else:
                name = op.get(by) or "other"
                key = (name, name)
            groups.setdefault(key, []).append(op)
        return groups

    def _workspace_name(self, workspace_id: Optional[str]) -> Optional[str]:
        if not workspace_id:
            return None
        try:
            name = self._session.fabric.workspace_name(workspace_id)
        except Exception:
            name = None
        if not name:
            from sempy_labs.migration._purview_to_fabric import (
                _destinations as destinations,
            )
            from sempy_labs.migration._purview_to_fabric._planning import Decisions

            try:
                name = destinations.workspace_names(Decisions(self._session.state)).get(
                    str(workspace_id).lower()
                )
            except Exception:
                name = None
        return name or workspace_id

    # -- changes -------------------------------------------------------------------------
    def propose(
        self,
        changes: List[Dict[str, Any]],
        rationale: str,
        title: Optional[str] = None,
        evidence: Optional[str] = None,
        strict: bool = True,
    ) -> Dict[str, Any]:
        """Suggest plan changes for a person to review in the tool.

            Each change is an intent, checked against the current plan:

            * ``{"intent": "include", "op_id": ..., "value": true|false}``
            * ``{"intent": "choice", "op_id": ..., "value": <one of the offered values>}``
            * ``{"intent": "value", "op_id": ..., "value": "<name or description>"}``
            * ``{"intent": "description", "op_id": "domain|...", "value": "<text>"}``
            * ``{"intent": "input", "op_id": ..., "aspect": "<input>", "value": ...}``
            * ``{"intent": "match", "source_key": ..., "value": {"workspace_id", "item_id"} | null}``
            * ``{"intent": "wave", "op_id": ..., "value": "<wave>" | null}``
            * ``{"intent": "priority", "op_id" | "source_key": ..., "value": {"level", "rationale", "evidence", "evidence_source"} | null}``
            * ``{"intent": "assign", "op_id": ..., "value": {"object_id" | "upn" | "name", "scope"} | null}``
            * ``{"intent": "note", "op_id": ..., "value": "<text>"}`` (a comment once accepted)
            * ``{"intent": "review", "op_id": ..., "value": {"status": "deferred" | "excluded" | "acknowledged", "reason", "until"} | null}``
              (hide, or reopen with null; excluding needs a reason)
            * ``{"intent": "rule", "value": {"name", "criteria": {...}, "action": {"intent", "aspect", "value"}}}``
        * ``{"intent": "policy_rule", "value": {"id", "title", "outcome", "when": {...}, "then": {...}}}``
          (proposal only: a person adds it to the policy as a draft and saves it)
            * ``{"intent": "destination", "group": "<gid from query('destinations')>", "value": <entry> | null}`` where an entry is
              ``{"workspace": {"id","name"} | {"new": {"name","capacity_id"}}, "lakehouse": {"id","name"} | {"new": {"name"}} | null, "domain": {"id","name"}}``
              (proposals only: a person applies a rule after its preview)

            A change may carry its own ``rationale``. :meth:`explain` lists what each
            operation allows. Invalid changes raise :class:`ProposalError` with the
            reasons (nothing is proposed) unless ``strict=False``, which proposes the
            valid ones and returns the others under ``skipped``.
        """

        return self._run(
            lambda: proposals.propose(
                self._session,
                changes,
                rationale,
                title=title,
                evidence=evidence,
                strict=strict,
                ctx=self._fresh_context(changes),
            )
        )

    def proposals(
        self, status: Optional[str] = "open", offset: int = 0, limit: int = 50
    ) -> Dict[str, Any]:
        """Proposals with their review status (``open``, ``closed``, ``withdrawn`` or None for all)."""

        records = sorted(
            proposals.refresh_reviews(self._session).records("proposals"),
            key=lambda p: p.get("created_at") or "",
            reverse=True,
        )
        rows = [
            proposals.proposal_summary(p)
            for p in records
            if status is None or p.get("status") == status
        ]
        return _page(rows, offset, limit)

    def withdraw(self, proposal_id: str) -> Dict[str, Any]:
        """Withdraw a proposal's open changes."""

        return self._run(
            lambda: proposals.withdraw_proposal(self._session, proposal_id)
        )

    def decide(
        self,
        op_id: str,
        intent: str,
        value: Any,
        rationale: Optional[str] = None,
        **extra: Any,
    ) -> Dict[str, Any]:
        """Record one change directly (no review step), e.g.
        ``decide(op_id, "wave", "Wave 1")``. It is recorded with this session's
        provenance, shows in the tool's history and voids affected approvals."""

        key = "source_key" if intent == "match" else "op_id"
        return self.change(
            [dict(extra, intent=intent, value=value, **{key: op_id})], rationale
        )

    def change(
        self, changes: List[Dict[str, Any]], rationale: Optional[str] = None
    ) -> Dict[str, Any]:
        """Record several changes directly (all or nothing); see :meth:`propose` for intents."""

        result = self._run(
            lambda: proposals.apply_direct(
                self._session,
                changes,
                rationale=rationale,
                ctx=self._fresh_context(changes),
            )
        )
        self._ctx = self._saved_ctx = None
        return json.loads(json.dumps(result, default=str))

    def organize(
        self,
        op_ids: List[str],
        wave: Any = ...,
        priority: Any = ...,
        assignee: Any = ...,
        rationale: Optional[str] = None,
        propose: bool = False,
    ) -> Dict[str, Any]:
        """Set the wave, priority and/or assignee of operations (directly, or as a
        proposal with ``propose=True``). Pass None to clear a value; omitted
        values are left as they are."""

        changes = []
        for op_id in op_ids:
            for intent, value in (
                ("wave", wave),
                ("priority", priority),
                ("assign", assignee),
            ):
                if value is not ...:
                    changes.append({"intent": intent, "op_id": op_id, "value": value})
        if not changes:
            raise ValueError("Give a wave, priority or assignee.")
        if propose:
            return self.propose(changes, rationale or "Organize work.")
        return self.change(changes, rationale)

    # -- comments --------------------------------------------------------------------------
    def comment(self, subject: str, text: str) -> Dict[str, Any]:
        """Comment on an operation (its ``op_id``), a source object (``object_key``),
        a proposal (``proposal_id``) or the whole migration (``"migration"``)."""

        record = self._run(lambda: proposals.add_comment(self._session, subject, text))
        return proposals.comment_view(record)

    def comments(
        self, subject: Optional[str] = None, offset: int = 0, limit: int = 100
    ) -> Dict[str, Any]:
        return self.query(
            "comments",
            filters={"subject": subject} if subject else None,
            offset=offset,
            limit=limit,
        )

    def request_review(
        self, message: str, proposal_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Ask a person to review (shown in the tool until someone marks it seen)."""

        record = self._run(
            lambda: proposals.add_comment(
                self._session,
                proposal_id or "migration",
                message,
                kind="review_request",
            )
        )
        return proposals.comment_view(record)

    def ask(
        self,
        op_ids: List[str],
        assignee: Any,
        note: Optional[str] = None,
        mode: str = "decide",
        value: Any = None,
        value_label: Optional[str] = None,
        subject: Optional[str] = None,
        label: Optional[str] = None,
        _extra: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Ask a person to make a decision, or to review a choice (FR-44).

        The operations are assigned to the person and a review request records the
        note, the mode and the choice. It is what the tool's "Ask someone..." records,
        so the person sees it in their Worklist under "Assigned to me".

        Parameters
        ----------
        op_ids : list[str]
            The operations the decision covers.
        assignee : str | dict
            A name, user principal name or object ID from :meth:`people`, or
            ``{"object_id" | "upn" | "name"}``.
        note : str, default=None
            A message for the person.
        mode : str, default="decide"
            ``decide``, ``review`` (confirm or change ``value``) or ``run`` (see
            :meth:`handoff`).
        value, value_label : default=None
            The choice to review, as recorded and in words.
        subject : str, default=None
            What is decided; defaults to the first operation.
        label : str, default=None
            The decision in words.
        """

        def run():
            ctx = self._context()
            wanted = assignee if isinstance(assignee, dict) else {"name": str(assignee)}
            try:
                person = proposals._resolve_person(dict(wanted), ctx)
            except proposals._Invalid as exc:
                raise ValueError(str(exc)) from None
            if not op_ids and not subject:
                raise ValueError("Give the operations or the subject to decide.")
            return proposals.ask_person(
                self._session,
                subject or op_ids[0],
                person,
                mode=mode,
                note=note,
                op_ids=op_ids,
                label=label,
                value=value,
                value_label=value_label,
                **{k: v for k, v in (_extra or {}).items() if v},
            )

        record, _ = self._run(run)
        self._ctx = None
        return proposals.comment_view(record)

    def handoff(
        self,
        op_ids: List[str],
        assignee: Any,
        note: Optional[str] = None,
        due: Optional[str] = None,
        decide: Optional[str] = None,
        label: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Hand changes off to a person to approve and run under their own identity
        (what the tool's "Hand off to run..." records; FR-44, AC-44.12).

        The changes are assigned to the person and leave your approval list until
        they run them, send them back or decline, or you withdraw the request.
        Nothing is sent: tell them yourself. It grants no access and is no approval.

        Parameters
        ----------
        op_ids : list[str]
            The changes to hand off.
        assignee : str | dict
            A name, user principal name or object ID from :meth:`people`, or
            ``{"object_id" | "upn" | "name"}``.
        note : str, default=None
            A message for the person.
        due : str, default=None
            When you need it by (an ISO date).
        decide : str, default=None
            With decisions still open: ``me`` (you decide first, they run) or
            ``them`` (they decide and run).
        label : str, default=None
            What is handed off, in words.
        """

        from sempy_labs.migration._purview_to_fabric._glance_ui import ASK_PREFIX

        if not op_ids:
            raise ValueError("Give the changes to hand off.")
        return self.ask(
            op_ids,
            assignee,
            note=note,
            mode="run",
            subject=f"{ASK_PREFIX}api.{op_ids[0]}",
            label=label or f"{len(op_ids):,} change(s)",
            _extra={"due": due, "decide": decide},
        )

    def reassign(
        self, comment_id: str, assignee: Any, note: Optional[str] = None
    ) -> Dict[str, Any]:
        """Give an open request (a hand off or a decision) to someone else."""

        def run():
            ctx = self._context()
            wanted = assignee if isinstance(assignee, dict) else {"name": str(assignee)}
            try:
                person = proposals._resolve_person(dict(wanted), ctx)
            except proposals._Invalid as exc:
                raise ValueError(str(exc)) from None
            return proposals.reassign_ask(self._session, comment_id, person, note)

        record, _ = self._run(run)
        self._ctx = None
        return proposals.comment_view(record)

    def send_back(
        self,
        comment_id: str,
        note: Optional[str] = None,
        op_ids: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Send a hand off back to whoever handed it to you (optionally only some of
        its changes). Returns the request that goes back to them."""

        record, _ = self._run(
            lambda: proposals.return_ask(
                self._session, comment_id, "sent_back", note, op_ids
            )
        )
        self._ctx = None
        return proposals.comment_view(record)

    def decline(self, comment_id: str, reason: str) -> Dict[str, Any]:
        """Decline a hand off, with the reason; its changes go back to whoever
        handed it to you. Returns the request that goes back to them."""

        record, _ = self._run(
            lambda: proposals.return_ask(self._session, comment_id, "declined", reason)
        )
        self._ctx = None
        return proposals.comment_view(record)

    def asks(self, open_only: bool = False) -> List[Dict[str, Any]]:
        """Delegated decisions (who asked whom, what for, and how it was answered)."""

        state = proposals.refresh_reviews(self._session)
        return [
            proposals.comment_view(c)
            for c in proposals.asks(state)
            if not (open_only and c.get("resolved_by"))
        ]

    def answer(
        self,
        comment_id: str,
        action: str = "decided",
        value_label: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Mark a delegated decision answered (``decided``, ``confirmed`` or
        ``withdrawn``) once the decision itself is recorded."""

        record = self._run(
            lambda: proposals.resolve_ask(
                self._session, comment_id, action, value_label
            )
        )
        return proposals.comment_view(record)

    def history(
        self,
        query: str = "",
        types: Optional[List[str]] = None,
        who: str = "",
        when: str = "all",
        since: Optional[str] = None,
        until: Optional[str] = None,
        outcome: str = "",
        offset: int = 0,
        limit: int = 50,
    ) -> Dict[str, Any]:
        """One page of the History activity log, filtered on the notebook side.

        ``types`` are any of runs, applied, undo, policy, decisions, requests,
        connections, reads and other; ``when`` is today, 7d, 30d, all or custom (with
        ``since``/``until`` dates, YYYY-MM-DD); ``outcome`` is applied, failed or
        undone. Changes are listed on their own (``in_run`` names their run). The
        result holds ``rows``, ``total``, ``offset`` and the facet ``counts`` (per
        type), ``who`` and ``outcomes``.
        """

        from sempy_labs.migration._purview_to_fabric import _history_query as hq
        from sempy_labs.migration._purview_to_fabric._widget import _actor_label

        state = self._session._require_connected()
        undoable = [t["task_id"] for t in self._session.undo_candidates()]
        params = {
            "query": query,
            "types": ",".join(types or []),
            "who": who,
            "when": when,
            "since": since or "",
            "until": until or "",
            "outcome": outcome,
        }
        events = hq.activity_events(state, _actor_label, undoable)
        _, facets = hq.query_activity(events, params)
        rows = hq.matching(events, params)
        offset = max(0, int(offset or 0))
        limit = max(1, min(int(limit or 50), 500))
        end = offset + limit
        return {
            "rows": rows[offset:end],
            "total": len(rows),
            "offset": offset,
            "limit": limit,
            "counts": facets["counts"],
            "who": [{"actor": a, "events": n} for a, n in facets["who"]],
            "outcomes": facets["outcomes"],
        }

    # -- read models -----------------------------------------------------------------------
    def read_models(self, plan: bool = True) -> Dict[str, List[Dict[str, Any]]]:
        """The rows of the derived read-model tables (see :data:`READ_MODELS`)."""

        state = self._session._require_connected()
        mid = state.migration["migration_id"]
        now = contract.utc_now()
        snapshot = state.latest_snapshot()
        sid = snapshot["snapshot_id"] if snapshot else None
        models: Dict[str, List[Dict[str, Any]]] = {}
        models["objects"] = [
            dict(r, migration_id=mid, refreshed_at=now) for r in self._object_rows()
        ]
        coverage_rows = []
        if snapshot is not None:
            coverage = self._session.coverage() or {}
            for d, n in (coverage.get("by_disposition") or {}).items():
                coverage_rows.append(
                    {"section": "disposition", "name": d, "disposition": d, "count": n}
                )
            for c in coverage.get("by_capability") or []:
                for d, n in (c.get("dispositions") or {}).items():
                    coverage_rows.append(
                        {
                            "section": "capability",
                            "name": c.get("capability"),
                            "disposition": d,
                            "count": n,
                            "destination": c.get("destination"),
                            "detail": c.get("kind"),
                        }
                    )
            for s in coverage.get("by_source") or []:
                coverage_rows.append(
                    {
                        "section": "source",
                        "name": s.get("source"),
                        "disposition": s.get("disposition"),
                        "count": s.get("assets"),
                        "destination": s.get("destination"),
                        "detail": s.get("behavior"),
                    }
                )
        models["coverage"] = [
            dict(r, migration_id=mid, snapshot_id=sid, refreshed_at=now)
            for r in coverage_rows
        ]
        operations = []
        if plan and snapshot is not None:
            ctx = self._read_context()
            for row in self._operation_rows():
                operations.append(
                    {
                        **{k: row.get(k) for k in READ_MODELS["operations"]},
                        "migration_id": mid,
                        "plan_id": ctx.plan["plan_id"],
                        "plan_revision": ctx.plan["revision"],
                        "source_keys": _json(
                            (ctx.ops[row["op_id"]].get("source_keys") or [])
                        ),
                        "depends_on": _json(row.get("depends_on") or []),
                        "choices": _json(
                            [c.get("value") for c in row.get("choices") or []]
                        ),
                        "choice": (
                            None
                            if row.get("choice") is None
                            else str(row.get("choice"))
                        ),
                        "before_json": _json(row.get("before")),
                        "after_json": _json(row.get("after")),
                        "blockers": _json(row.get("blockers") or []),
                        "warnings": _json(row.get("warnings") or []),
                        "refreshed_at": now,
                    }
                )
        models["operations"] = operations
        models["object_map"] = (
            [
                dict(r, migration_id=mid, refreshed_at=now)
                for r in self._object_map_rows()
            ]
            if plan
            else []
        )
        models["proposals"] = [
            dict(
                r,
                migration_id=mid,
                value_json=_json(r.get("value")),
                base_json=_json(r.get("base")),
                refreshed_at=now,
            )
            for r in self._proposal_rows()
        ]
        models["comments"] = [
            dict(proposals.comment_view(c), migration_id=mid, refreshed_at=now)
            for c in state.records("comments")
        ]
        return {
            name: [_cast(r, READ_MODELS[name]) for r in rows]
            for name, rows in models.items()
        }

    def refresh_read_models(self, plan: bool = True) -> Dict[str, Any]:
        """Rewrite this migration's rows of the read-model tables
        (``purview_migration_v_<name>`` in the state lakehouse).

        They are derived from the migration state, safe to rebuild at any time,
        and never read back by the tool. Returns the table names and row counts.
        """

        state = self._session._require_connected()
        models = self.read_models(plan=plan)
        written = {}
        for name, rows in models.items():
            if name == "operations" and not plan:
                continue  # left as last written; refreshing needs a plan
            table = self._run(
                lambda: self._session.store.write_read_model(
                    name, state.migration["migration_id"], rows, READ_MODELS[name]
                )
            )
            written[name] = {"table": table, "rows": len(rows)}
        return written


def _blocked_error():
    from sempy_labs.migration._purview_to_fabric._engine import MigrationBlockedError

    return MigrationBlockedError


PurviewToFabricSession.BlockedError = _blocked_error()


def _without_log_tracebacks(cls):
    """Run every public method inside quiet_logs(): Semantic Link's tracebacks of
    failed REST calls the tool handles (e.g. 404 for a removed item) stay out of the
    output; errors still reach the caller as exceptions."""

    import functools

    for name, member in list(vars(cls).items()):
        if name.startswith("_") or not callable(member) or isinstance(member, type):
            continue

        def wrap(method):
            @functools.wraps(method)
            def quiet(*args, **kwargs):
                with quiet_logs():
                    return method(*args, **kwargs)

            return quiet

        setattr(cls, name, wrap(member))
    return cls


_without_log_tracebacks(PurviewToFabricSession)


def _azure_credential_token(credential: Any, scope: str) -> Callable[[], str]:
    import time

    from sempy_labs.migration._purview_to_fabric._auth import register_token_cache

    cache: Dict[str, Any] = {}

    def token() -> str:
        # Credentials such as AzureCliCredential start a process per request.
        if not cache or cache["expires_on"] - 300 < time.time():
            access = credential.get_token(scope)
            cache.update(token=access.token, expires_on=access.expires_on)
        return cache["token"]

    token.forget_token = cache.clear  # type: ignore[attr-defined]
    return register_token_cache(token)


class _ReusedTokens:
    """A credential that reuses each scope's token until shortly before it expires.

    Credentials such as ``AzureCliCredential`` start a process for every token
    request (seen on a workstation: 18 requests, 32 s of a 3-minute connect).
    """

    def __init__(self, credential: Any):
        import threading

        from sempy_labs.migration._purview_to_fabric._auth import (
            register_token_cache,
        )

        self._credential = credential
        self._tokens: Dict[Any, Any] = {}
        self._lock = threading.Lock()
        register_token_cache(self)

    def forget_token(self) -> None:
        with self._lock:
            self._tokens.clear()

    def get_token(self, *scopes: str, **kwargs: Any) -> Any:
        import time

        # Default options (claims=None, enable_cae=False, ...) do not change the token.
        options = {k: v for k, v in kwargs.items() if v is not None and v is not False}
        if options:
            return self._credential.get_token(*scopes, **options)
        with self._lock:
            access = self._tokens.get(scopes)
            if access is None or access.expires_on - 300 < time.time():
                access = self._tokens[scopes] = self._credential.get_token(*scopes)
            return access

    def __getattr__(self, name: str) -> Any:
        return getattr(self._credential, name)


@log
def purview_to_fabric_session(
    purview_account: str,
    workspace: Optional[str | UUID] = None,
    lakehouse: Optional[str | UUID] = None,
    migration_id: Optional[str] = None,
    credential: Optional[Any] = None,
    purview_credential: Optional[Any] = None,
    purview_auth: Optional[str] = None,
    agent: Optional[str] = None,
    model: Optional[str] = None,
    connect: bool = True,
) -> PurviewToFabricSession:
    """
    Opens a Purview to Fabric migration from Python, for scripts and AI agents.

    It works on the same migration state as the :func:`purview_to_fabric` tool:
    inventory, paged queries of the inventory and plan, explanations, review
    packets, comments, direct changes and proposals that a person accepts or
    rejects in the tool. Approving and executing are not part of this API; they
    stay with a person in the tool.

    Everything runs as the signed-in identity. An AI agent using this API acts as
    that person, with that person's Fabric and Purview permissions, so Fabric
    access control decides what it can read and change. ``agent`` and ``model``
    are recorded on every change as declared provenance (audit metadata only).
    The tool sends nothing to any AI service; an agent you run may send the
    metadata it reads to its model.

    Inside a Fabric notebook the notebook's identity is used for Fabric and the
    lakehouse. Outside Fabric (for example a coding agent on a workstation), pass
    ``credential`` (an ``azure.identity`` credential such as
    ``AzureCliCredential()``) and both ``workspace`` and ``lakehouse``; the state
    is then read and written through OneLake, which needs the ``deltalake``
    package (``pip install "semantic-link-labs[purview-to-fabric]"``).

    Parameters
    ----------
    purview_account : str
        The Purview account name (the ``<account>`` in ``https://<account>.purview.azure.com``).
    workspace : str | uuid.UUID, default=None
        The Fabric workspace that holds the migration-state lakehouse.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    lakehouse : str | uuid.UUID, default=None
        The lakehouse that stores the migration state. Defaults to None which
        uses the lakehouse attached to the notebook.
    migration_id : str, default=None
        Open a specific migration. Defaults to the latest migration of the account.
    credential : azure.core.credentials.TokenCredential, default=None
        Signs in to Fabric, OneLake and Purview outside a Fabric notebook.
    purview_credential : azure.core.credentials.TokenCredential, default=None
        A separate credential for Purview. Defaults to ``credential``.
    purview_auth : str, default=None
        ``"device_code"`` signs in to Purview interactively (prints a URL and code).
        Defaults to None, which uses the supplied credential, the active service
        principal context, or the notebook identity.
    agent : str, default=None
        The name of the AI agent using this session, e.g. ``"Fabric Copilot"``.
    model : str, default=None
        The agent's model, e.g. ``"gpt-5"``.
    connect : bool, default=True
        Connect right away. With False, call ``connect()`` on the session before
        anything else; connecting needs no Purview access.

    Returns
    -------
    PurviewToFabricSession
        The migration session. See the `agent guide <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Purview%20to%20Fabric%20Migration%20-%20AI%20agents.md>`_ for the full API.

    Raises
    ------
    ValueError
        If ``purview_auth`` is not supported or a credential, workspace, or
        lakehouse is missing outside a Fabric notebook.
    RuntimeError
        If ``connect=True`` and the migration cannot be opened.

    See Also
    --------
    purview_to_fabric : Review, approve, and run changes in a Fabric notebook.
    """

    import importlib
    import sys
    import types

    from sempy_labs.migration._purview_to_fabric._auth import (
        credential_token_provider,
        default_token_provider,
        device_code_token_provider,
    )
    from sempy_labs.migration._purview_to_fabric._engine import MigrationSession
    from sempy_labs.migration._purview_to_fabric._fabric import (
        SemanticLinkFabricAdapter,
    )
    from sempy_labs.migration._purview_to_fabric._state import LakehouseStateStore
    import sempy_labs._authentication as sll_auth

    if purview_auth not in (None, "device_code"):
        raise ValueError("purview_auth must be None or 'device_code'.")
    try:
        in_fabric = hasattr(importlib.import_module("notebookutils"), "credentials")
    except ImportError:
        in_fabric = False
    around: Optional[Callable[[Callable[[], Any]], Any]] = None
    onelake_token = None
    if credential is not None:
        credential = _ReusedTokens(credential)
    if purview_credential is not None:
        purview_credential = _ReusedTokens(purview_credential)
    if credential is not None or not in_fabric:
        if credential is None:
            raise ValueError(
                "Outside a Fabric notebook pass credential=, e.g. "
                "azure.identity.AzureCliCredential()."
            )
        if not in_fabric:
            if workspace is None or lakehouse is None:
                raise ValueError(
                    "Outside a Fabric notebook pass both workspace and lakehouse."
                )
            # Semantic Link Labs imports notebookutils even when it uses the given credential.
            sys.modules.setdefault("notebookutils", types.ModuleType("notebookutils"))
            onelake_token = _azure_credential_token(
                credential, "https://storage.azure.com/.default"
            )
        provider = sll_auth.ServicePrincipalTokenProvider(credential)

        def around(call):  # noqa: F811
            reset = sll_auth.token_provider.set(provider)
            try:
                return call()
            finally:
                sll_auth.token_provider.reset(reset)

    run = around or (lambda call: call())
    if purview_auth == "device_code":
        token = device_code_token_provider(
            None,
            prompt=lambda d: print(
                f"To sign in to Purview, open {d['verification_uri']} and enter the code "
                f"{d['user_code']} (expires {d['expires_on']})."
            ),
        )
    elif purview_credential is not None or credential is not None:
        token = credential_token_provider(
            purview_credential or credential, "credential"
        )
    else:
        token = default_token_provider(None)

    def build():
        store = LakehouseStateStore(
            lakehouse=lakehouse, workspace=workspace, onelake_token=onelake_token
        )
        return MigrationSession(
            purview_account=purview_account,
            store=store,
            fabric=SemanticLinkFabricAdapter(),
            purview_token_provider=token,
            workspace=str(store.workspace_id),
            migration_id=migration_id,
        )

    session = PurviewToFabricSession(
        run(build), agent=agent, model=model, around=around
    )
    if connect:
        summary = session.connect()
        if summary.get("blocked"):
            raise RuntimeError(
                summary.get("message") or "The migration cannot be opened."
            )
    return session


def _assessment_rows(report: Dict[str, Any]) -> List[Dict[str, Any]]:
    """The assessment flattened to ``section, item, metric, value`` rows."""

    rows = [
        {
            "section": "snapshot",
            "item": report.get("snapshot_id"),
            "metric": "status",
            "value": report.get("snapshot_status"),
        }
    ]
    for r in report["reconciliation"]:
        rows.append(
            {
                "section": "reconciliation",
                "item": r["entity"],
                "metric": "read",
                "value": r["read"],
                "status": r["status"],
                "lower_bound": r["lower_bound"],
                "next_action": r["next_action"],
            }
        )
    for r in report["coverage"]["fields"]:
        for metric in ("go", "later", "kept"):
            rows.append(
                {
                    "section": "coverage",
                    "item": r["field"],
                    "metric": metric,
                    "value": r[metric],
                }
            )
    for metric, value in report["effort"].items():
        if metric == "operations_by_kind":
            for kind, n in value.items():
                rows.append(
                    {
                        "section": "effort",
                        "item": kind,
                        "metric": "operations",
                        "value": n,
                    }
                )
        else:
            rows.append(
                {"section": "effort", "item": None, "metric": metric, "value": value}
            )
    return rows
