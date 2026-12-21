"""Work queues, review statuses, facets and groups over the plan's operations.

Large estates are triaged as groups rather than item lists: operations that
share a kind and a reason (for example 5,000 shortcuts that all need a Fabric
connection) form one group, split by the source account or workspace they
belong to. Everything here is computed in the notebook from the operation rows;
the browser only receives counts, one page of groups and one page of items.

Review statuses (recorded as ``review`` decisions, reversible):

* ``deferred`` - not now (optionally until a wave or date); the operation is
  left out of the plan until it is reopened.
* ``excluded`` - will not migrate, with a reason; left out of the plan.
* ``acknowledged`` - reviewed and accepted as it is (typically guided work, a
  gap or preserved metadata); nothing changes.

Hidden operations come back by themselves, flagged, when their source changes.
"""

from sempy_labs.migration._purview_to_fabric._timings import timed as _timed
import re
from collections import Counter
from typing import Any, Dict, Iterable, List, Optional
from urllib.parse import urlparse

from sempy_labs.migration._purview_to_fabric import _contract as contract

QUEUES = (
    "needs",
    "suggestions",
    "matching",
    "ready",
    "blocked",
    "drifted",
    "done",
    "hidden",
)
REVIEW_STATUSES = ("deferred", "excluded", "acknowledged")
FACETS = (
    "kind",
    "source",
    "disposition",
    "status",
    "workspace",
    "assignee",
    "wave",
    "priority",
    "decided_by",
)
GROUP_PAGE = 20
# Impact: the customer's priority first, then how much other work waits for it.
PRIORITY_WEIGHT = {"critical": 1000, "high": 100, "medium": 10, "low": 1}
SORTS = ("impact", "count", "name")
SUB_CAP = 25
FACET_CAP = 50
_SEARCHED = ("title", "source_label", "destination_label", "source_qn", "op_id")
_ATTENTION = ("pending", "blocked", "uncertain", "failed")


def host_of(qualified_name: Optional[str]) -> Optional[str]:
    """The account or server of a qualified name (``https://acct.dfs...`` -> ``acct``)."""

    if not qualified_name:
        return None
    try:
        parsed = urlparse(qualified_name)
        if parsed.netloc:
            return parsed.netloc.split("@")[-1].split(".")[0] or None
    except ValueError:
        pass
    return qualified_name.split("/")[0][:60] or None


def open_decisions(op: Dict[str, Any]) -> List[str]:
    """What is still to decide on an operation: inputs without a value, by aspect,
    and ``guided`` when guided-setup steps are not recorded as done."""

    opened = [
        str(i.get("aspect"))
        for i in op.get("inputs") or []
        # A destination this plan creates is decided: its ID is known once it runs.
        if i.get("aspect") and i.get("value") in (None, "") and not i.get("planned")
    ]
    if any(not c.get("done") for c in op.get("checklist") or []):
        opened.append("guided")
    return sorted(set(opened))


# Blockers that are not a question to answer: this actor's access falls short, or the
# operation waits for another one. Work with open decisions is still decided around
# them (whoever can write there runs it).
_NOT_A_QUESTION = (
    "Workspace Admin permission must be verified",
    "Existing workspace roles cannot be read",
    "Existing domain roles cannot be read",
    "Needs Contributor on '",
    "Existing shortcuts in the lakehouse cannot be read",
    "The target lakehouse cannot be read",
    "Waiting for its prerequisite",
)


# Blockers that ask a question (or wait for other work).
DECISION_BLOCKERS = (
    "Review the principals,",
    "A principal already has another workspace role",
    "Choose ",
    "Provide ",
    "Manual setup pending",
    "Waiting for its prerequisite",
)


def decision_reason(row: Dict[str, Any]) -> str:
    """The blocker a person answers: with decisions open, the first blocker that asks
    for one; otherwise the first blocker."""

    blockers = row.get("blockers") or [""]
    if open_decisions(row):
        for b in blockers:
            if not str(b).startswith(_NOT_A_QUESTION):
                return b
    return blockers[0]


def reason_key(text: Optional[str]) -> str:
    """Reasons that differ only in the names they quote, or in numbers, are one reason."""

    return re.sub(r"\d+", "N", (text or "").split("'")[0]).strip()[:160]


def reason_label(text: Optional[str]) -> str:
    text = text or ""
    if "'" not in text:
        return text
    return text.split("'")[0].strip() + " \u2026 (each names its own)"


# Where it lands: one decision per source group (Where it goes), not per operation.
DESTINATION_ASPECTS = ("workspace", "lakehouse", "workspace_id", "lakehouse_id")


def questions(op: Dict[str, Any]) -> List[str]:
    """The questions a person answers before an open operation can run, as codes:
    ``destination`` (where its group lands), ``connection``, ``guided`` (steps done by
    hand), ``input:<aspect>`` or ``choice:<aspect>``. Empty when nothing is asked: it
    is ready, or waits for other work or for someone who can write there."""

    opened = set()
    destination = op.get("destination") or {}
    for item in op.get("inputs") or []:
        aspect = item.get("aspect")
        if aspect and item.get("value") in (None, ""):
            planned = destination.get(f"{aspect}_id", destination.get(aspect))
            if isinstance(planned, dict) and planned.get("op"):
                # A planned create answers it (the input shows only existing IDs).
                continue
            opened.add(str(aspect))
    found = []
    if opened & set(DESTINATION_ASPECTS):
        found.append("destination")
    if "connection" in opened:
        found.append("connection")
    choice = op.get("choice_aspect")
    for aspect in sorted(opened - set(DESTINATION_ASPECTS) - {"connection"}):
        # An edited value (a rename) belongs to the open choice it completes.
        code = f"choice:{choice}" if aspect == "value" and choice else f"input:{aspect}"
        if code not in found:
            found.append(code)
    if op.get("status") == "guided" or any(
        not c.get("done") for c in op.get("checklist") or []
    ):
        found.append("guided")
    if (
        not found
        and op.get("status") == "needs_decision"
        and not all(
            str(b).startswith(_NOT_A_QUESTION) for b in op.get("blockers") or [""]
        )
    ):
        found.append(f"choice:{op.get('choice_aspect') or 'other'}")
    return found


def where_of(op: Dict[str, Any], asset: Optional[Dict[str, Any]] = None) -> tuple:
    """``(source, account)`` an operation lands from: its source group's account
    (``family|source|account``), else its asset's source and host."""

    parts = str(op.get("destination_account") or "").split("|")
    if len(parts) >= 3:
        return parts[1], parts[2]
    asset = asset or {}
    return str(asset.get("source") or ""), str(
        host_of(asset.get("qualified_name")) or ""
    )


def question_unit(op: Dict[str, Any], question: str, where: tuple) -> tuple:
    """The decision (Worklist card) a question belongs to: where one source group lands,
    the work of one kind from one source account (its connection, steps and choices),
    or one item's own choice. ``where`` is ``(source, account)``."""

    if question == "destination":
        return ("destination", op.get("destination_group") or op.get("scope") or "")
    kind = op.get("kind")
    if (
        question == "choice:reuse"
        or kind in DOMAIN_SETTING_KINDS
        or kind == "assign_workspace_role"
    ):
        return (question, kind, op.get("base_op") or op["op_id"])
    # One card per kind and source account: its connection, steps and choices are
    # answered together.
    return (kind,) + tuple(where)


# The reason of a card whose question is the Fabric connection. With a policy, every
# account without a matching connection is one decision: the connections card.
CONNECTION_REASON = "Choose the Fabric connection"
CONNECTIONS_CARD = ("connections",)


def card_row(op: Dict[str, Any], asset: Optional[Dict[str, Any]] = None) -> Dict:
    """The fields of an operation that decide its Worklist card, as enrich sets them."""

    from sempy_labs.migration._purview_to_fabric._delegation import op_scope

    asset = asset or {}
    row = {
        k: op.get(k)
        for k in (
            "op_id",
            "kind",
            "status",
            "inputs",
            "checklist",
            "blockers",
            "choice_aspect",
            "choices",
            "destination_label",
            "title",
            "phase",
        )
    }
    row["source"] = asset.get("source") or (
        "Definitions" if op.get("phase") == "definitions" else "Other metadata"
    )
    row["account"] = host_of(asset.get("qualified_name"))
    row["scope"] = op_scope(op)
    row["reason"] = reason_key(decision_reason(row))
    return row


def card_key(row: Dict[str, Any], grouped: bool = False) -> tuple:
    """The Worklist card of an open operation (see :func:`worklist`); with
    ``grouped``, every card asking for the connection is one (the connections card)."""

    if grouped and str(row.get("reason") or "").startswith(CONNECTION_REASON):
        return CONNECTIONS_CARD
    return (group_key(row), sub_key(row))


def home_queue(row: Dict[str, Any]) -> str:
    """The queue an operation belongs to when hiding is ignored."""

    status = row.get("status")
    review = row.get("review") or {}
    if review.get("status") in ("deferred", "excluded") and status == "excluded":
        # Hiding left it out of the plan; it belongs where it was before.
        status = review.get("status_before") or status
    if row.get("outcome") == contract.APPLIED or status == "applied":
        return "done"
    if row.get("resurfaced"):
        return "needs"
    if status in ("noop", "excluded", "deferred"):
        return "hidden"
    if row.get("drifted"):
        return "drifted"
    if status == "blocked" or row.get("outcome") in _ATTENTION:
        return "blocked"
    if status == "ready":
        return "ready"
    return "needs"


def queue_of(row: Dict[str, Any]) -> str:
    review = (row.get("review") or {}).get("status")
    if review in REVIEW_STATUSES and not row.get("resurfaced"):
        return "hidden"
    return home_queue(row)


def capability_ready(review: Any) -> bool:
    """A deferral that waits for a Fabric capability this version marks available: it
    resurfaces, still deferred, until a person reopens it (AC-93.4)."""

    from sempy_labs.migration._purview_to_fabric._policy import CAPABILITIES

    until = str((review or {}).get("until") or "") if isinstance(review, dict) else ""
    return until.startswith("capability:") and bool(
        CAPABILITIES.get(until.split(":", 1)[1])
    )


@_timed("publish.enrich")
def enrich(
    rows: List[Dict[str, Any]],
    ops: Dict[str, Dict[str, Any]],
    decisions: Any,
    assets: Dict[str, Dict[str, Any]],
    open_by_op: Dict[str, int],
) -> None:
    """Add review status, source, account, suggestions, impact and queue to rows."""

    dependents: Dict[str, int] = {}
    for op in ops.values():
        for dep in op.get("depends_on") or []:
            dependents[dep] = dependents.get(dep, 0) + 1
    for row in rows:
        op = ops.get(row["op_id"]) or {}
        base = op.get("base_op") or row["op_id"]
        review = decisions.get(base, "review")
        record = decisions.record(base, "review") if review else None
        provenance = (record or {}).get("provenance") or {}
        resurfaced = bool(
            isinstance(review, dict)
            and review.get("status") in REVIEW_STATUSES
            and review.get("source_hashes") is not None
            and list(review["source_hashes"]) != list(op.get("source_hashes") or [])
        ) or capability_ready(review)
        asset = next(
            (assets[k] for k in op.get("source_keys") or [] if k in assets), None
        )
        row["review"] = (
            dict(
                {
                    k: review.get(k)
                    for k in ("status", "reason", "until", "status_before")
                },
                rule=review.get("by_policy"),
                by=provenance.get("actor"),
                at=provenance.get("decided_at"),
            )
            if isinstance(review, dict)
            else None
        )
        row["resurfaced"] = resurfaced
        row["source"] = (asset or {}).get("source") or (
            "Definitions" if row.get("phase") == "definitions" else "Other metadata"
        )
        row["source_qn"] = (asset or {}).get("qualified_name")
        row["account"] = host_of((asset or {}).get("qualified_name"))
        row["suggested"] = open_by_op.get(row["op_id"], 0)
        row["reason"] = reason_key(decision_reason(row))
        row["dependents"] = dependents.get(row["op_id"], 0)
        row["impact"] = PRIORITY_WEIGHT.get(row.get("priority"), 0) + row["dependents"]
        row["home_queue"] = home_queue(row)
        row["queue"] = queue_of(row)


def queue_counts(
    rows: Iterable[Dict[str, Any]], suggestions: int, matching: int
) -> Dict[str, int]:
    counts = Counter(r["queue"] for r in rows)
    result = {q: counts.get(q, 0) for q in QUEUES}
    result["suggestions"] = suggestions
    result["matching"] = matching
    return result


def _facet_value(row: Dict[str, Any], facet: str) -> Optional[str]:
    if facet == "workspace":
        return row.get("scope")
    if facet == "assignee":
        return row.get("assignee_key")
    return row.get(facet)


def _in_queue(row: Dict[str, Any], queue: str, show_hidden: bool) -> bool:
    if not queue:
        return show_hidden or row["queue"] != "hidden"
    if row["queue"] == queue:
        return True
    return show_hidden and row["queue"] == "hidden" and row["home_queue"] == queue


def matching(
    rows: Iterable[Dict[str, Any]], params: Dict[str, Any], skip: Optional[str] = None
) -> List[Dict[str, Any]]:
    """Rows in the selected queue that match the search and facets (``skip`` ignores one facet)."""

    queue = params.get("queue") or ""
    show_hidden = bool(params.get("show_hidden"))
    query = str(params.get("query") or "").strip().casefold()
    result = []
    for row in rows:
        if not _in_queue(row, queue, show_hidden):
            continue
        if query and not any(
            query in str(row.get(f) or "").casefold() for f in _SEARCHED
        ):
            continue
        ok = True
        for facet in FACETS:
            wanted = params.get(facet)
            if not wanted or facet == skip:
                continue
            if facet == "assignee" and wanted == "__mine":
                ok = bool(row.get("assigned_to_me"))
            elif facet == "assignee" and wanted == "__none":
                ok = not (row.get("assigned_actor") or row.get("assigned_scope"))
            elif facet in ("wave", "priority") and wanted == "__none":
                ok = not row.get(facet)
            else:
                ok = str(_facet_value(row, facet) or "") == str(wanted)
            if not ok:
                break
        # Exact scopes from a drill-down or a blocker link (not a text search).
        if ok and params.get("sub") and sub_key(row) != params["sub"]:
            ok = False
        if ok and params.get("reason") and row.get("reason") != params["reason"]:
            ok = False
        if ok and params.get("rule") and params["rule"] not in (row.get("rules") or []):
            ok = False
        if ok and params.get("suggested") and not row.get("suggested"):
            ok = False
        if ok and params.get("resurfaced") and not row.get("resurfaced"):
            ok = False
        if (
            ok
            and params.get("policy_hidden")
            and not (row.get("review") or {}).get("rule")
        ):
            # Hidden by policy: hidden rows a rule deferred or hid (AC-94.5).
            ok = False
        if ok and params.get("out") and not _in_out(row, params):
            ok = False
        if ok and params.get("changed") and not row.get("changed"):
            ok = False
        if ok:
            result.append(row)
    return result


def _in_out(row: Dict[str, Any], params: Dict[str, Any]) -> bool:
    """One reason the policy strip lists for deferred or hidden work (FR-94): the
    operations of that bucket, deferred or hidden by that rule (``out_rule``) or for
    that plan reason (``out_text``)."""

    from sempy_labs.migration._purview_to_fabric import _policy as policy

    review = (row.get("review") or {}).get("status")
    if review not in ("deferred", "excluded"):
        review = None
    if policy.out_bucket(row, review) != params["out"]:
        return False
    rule, text = policy.out_key(row, row.get("policy") or {})
    if params.get("out_rule"):
        return rule == params["out_rule"]
    if params.get("out_text"):
        return not rule and text == params["out_text"]
    return True


def facet_counts(
    rows: List[Dict[str, Any]],
    params: Dict[str, Any],
    labels: Dict[str, Dict[str, str]],
) -> Dict[str, List[List[Any]]]:
    """``{facet: [[value, label, count], ...]}`` for the current queue and other facets."""

    result = {}
    for facet in FACETS:
        counts = Counter(
            str(_facet_value(r, facet) or "")
            for r in matching(rows, params, skip=facet)
        )
        names = labels.get(facet) or {}
        result[facet] = [
            [value, names.get(value) or value or "(none)", n]
            for value, n in counts.most_common(FACET_CAP)
        ]
    return result


def common_decisions(
    rows: List[Dict[str, Any]], reason: str = ""
) -> List[Dict[str, Any]]:
    """The decisions every open operation in ``rows`` offers in the same form; the one
    that answers the rows' blocker (for example the connection) comes first."""

    open_rows = [
        r
        for r in rows
        if r.get("outcome") != contract.APPLIED
        and r.get("status") not in ("applied", "noop")
    ]
    if not open_rows:
        return []
    found: List[Dict[str, Any]] = []
    choices = {
        (
            r.get("choice_aspect"),
            tuple(str(c.get("value")) for c in r.get("choices") or []),
        )
        for r in open_rows
    }
    if len(choices) == 1:
        aspect, values = next(iter(choices))
        if aspect and values:
            labels = {
                str(c.get("value")): c.get("label")
                for c in open_rows[0].get("choices") or []
            }
            found.append(
                {
                    "intent": "choice",
                    "aspect": aspect,
                    "label": aspect.replace("_", " ").capitalize(),
                    "options": [[v, labels.get(v) or v] for v in values],
                }
            )
    aspects = None
    for row in open_rows:
        texts = {
            i.get("aspect")
            for i in row.get("inputs") or []
            if (i.get("kind") or "text") == "text"
        }
        aspects = texts if aspects is None else aspects & texts
    first = {i.get("aspect"): i for i in open_rows[0].get("inputs") or []}
    for aspect in sorted(aspects or []):
        found.append(
            {
                "intent": "input",
                "aspect": aspect,
                "label": first[aspect].get("label") or aspect,
            }
        )
    words = (reason or "").casefold()
    found.sort(key=lambda d: d["aspect"].casefold() not in words)
    return found


def _summary(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    return {
        "count": len(rows),
        "suggested": sum(1 for r in rows if r.get("suggested")),
        "critical": sum(1 for r in rows if r.get("priority") == "critical"),
        "hidden": sum(1 for r in rows if r["queue"] == "hidden"),
        "resurfaced": sum(1 for r in rows if r.get("resurfaced")),
        "ruled": sum(1 for r in rows if r.get("rule")),
        "impact": sum(r.get("impact", 0) for r in rows),
        "statuses": dict(Counter(r.get("status") for r in rows)),
        # Display only: lets the group card draw its disposition bar.
        "dispositions": dict(Counter(r.get("disposition") or "" for r in rows)),
    }


def digest(rows: Iterable[Dict[str, Any]]) -> str:
    """Identifies exactly which operations, in which form, a selection stands for."""

    return contract.payload_hash(
        sorted([r["op_id"], r.get("fingerprint")] for r in rows)
    )


def group_key(row: Dict[str, Any]) -> str:
    return contract.payload_hash([row.get("kind"), row.get("reason")])[:16]


# Settings of one Fabric domain (FR-88): one decision per domain.
DOMAIN_SETTING_KINDS = (
    "assign_domain_role",
    "set_domain_certifiers",
    "set_domain_default_label",
)


def sub_label(row: Dict[str, Any]) -> str:
    if row.get("access_mapping"):
        principals = (row.get("after") or {}).get("principals") or []
        labels = row.get("principal_labels") or {}
        who = ", ".join(
            str(labels.get(p.get("id")) or contract.principal_name(p))
            for p in principals
        )
        return f"{row.get('destination_label') or ''} · {row.get('fabric_role') or ''} · {who}"
    if row.get("kind") in DOMAIN_SETTING_KINDS:
        return f"Domain {row.get('destination_label') or ''}".strip()
    if row.get("choice_aspect") == "reuse" and row.get("choices"):
        # Each item reuses its own existing resource, so each is its own decision
        # (grouped, their choices differ and nothing could be decided).
        name = row.get("destination_label") or row.get("title") or ""
        if row.get("kind") in ("create_domain", "reuse_domain"):
            return f"Domain {name}".strip()
        return f"{row.get('source') or 'Tenant-wide'} \u00b7 {name}"
    if row.get("account"):
        return f"{row['source']} \u00b7 {row['account']}"
    return row.get("scope_name") or row.get("scope") or "Tenant-wide"


def sub_key(row: Dict[str, Any]) -> str:
    return contract.payload_hash(sub_label(row))[:16]


def groups(rows: List[Dict[str, Any]], sort: str = "impact") -> List[Dict[str, Any]]:
    """Operations grouped by kind and reason, then by source account or workspace.

    ``sort`` is ``impact`` (critical work, then priority and dependent work, then
    size), ``count`` or ``name``.
    """

    by_group: Dict[str, List[Dict[str, Any]]] = {}
    for row in rows:
        by_group.setdefault(group_key(row), []).append(row)
    result = []
    for key, members in by_group.items():
        subs: Dict[str, List[Dict[str, Any]]] = {}
        for row in members:
            subs.setdefault(sub_key(row), []).append(row)
        sub_rows = sorted(
            subs.values(),
            key=lambda s: (
                (-sum(r.get("impact", 0) for r in s) if sort == "impact" else 0),
                -len(s),
                sub_label(s[0]),
            ),
        )
        first = members[0]
        reason_text = decision_reason(first)
        result.append(
            {
                "key": key,
                "kind": first.get("kind"),
                "reason": reason_label(reason_text) if first.get("reason") else "",
                **_summary(members),
                "digest": digest(members),
                "decisions": common_decisions(members, reason_text),
                "subs": [
                    {
                        "key": sub_key(s[0]),
                        "label": sub_label(s[0]),
                        **_summary(s),
                        "digest": digest(s),
                        "decisions": common_decisions(s, reason_text),
                    }
                    for s in sub_rows[:SUB_CAP]
                ],
                "subs_total": len(sub_rows),
            }
        )
    if sort == "name":
        result.sort(key=lambda g: (str(g["kind"]), str(g["reason"])))
    elif sort == "count":
        result.sort(key=lambda g: (-g["count"], str(g["kind"])))
    else:
        result.sort(
            key=lambda g: (-g["critical"], -g["impact"], -g["count"], str(g["kind"]))
        )
    return result


def in_group(
    rows: Iterable[Dict[str, Any]], group: Optional[str], sub: Optional[str]
) -> List[Dict[str, Any]]:
    return [
        r
        for r in rows
        if (not group or group_key(r) == group) and (not sub or sub_key(r) == sub)
    ]


STAGES = (
    "Where it goes",
    "Manual landing",
    "Connections",
    "Mirrored databases",
    "Hive backing storage",
    "Domains",
    "Other",
)


def stage_of(row: Dict[str, Any]) -> str:
    kind = str(row.get("kind") or "")
    source = str(row.get("source") or "").casefold()
    if kind == "guided_landing":
        return "Manual landing"
    if "hive" in source:
        return "Hive backing storage"
    if "shortcut" in kind:
        return "Connections"
    if "mirror" in kind:
        return "Mirrored databases"
    if "domain" in kind:
        return "Domains"
    return "Other"


def item_key(row: Dict[str, Any]) -> str:
    return row.get("source_qn") or row.get("source_label") or row["op_id"]


def is_open_decision(row: Dict[str, Any]) -> bool:
    """Waiting on a person: a missing answer, or guided landing work to acknowledge.

    Work that is also blocked (for example for someone who can write there, or by a
    read this identity cannot make) is still a decision while its answers are open:
    whoever decides it is not always whoever runs it."""

    if row["queue"] == "needs":
        return row.get("status") in ("needs_decision", "guided")
    return (
        row["queue"] == "blocked"
        and row.get("status") == "blocked"
        and bool(open_decisions(row))
        and all(
            str(b).startswith(_NOT_A_QUESTION + DECISION_BLOCKERS)
            for b in row.get("blockers") or []
        )
    )


def worklist(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The decisions left: open operations that ask the same question about the same
    source, account or workspace are one decision. Ordered by stage, then by how many
    items each settles."""

    units: Dict[Any, List[Dict[str, Any]]] = {}
    for row in rows:
        if is_open_decision(row):
            units.setdefault((group_key(row), sub_key(row)), []).append(row)
    result = []
    for (gk, sk), members in units.items():
        first = members[0]
        reason_text = decision_reason(first)
        result.append(
            {
                "id": f"{gk}.{sk}",
                "group": gk,
                "sub": sk,
                "kind": first.get("kind"),
                "stage": stage_of(first),
                "label": sub_label(first),
                "reason": reason_label(reason_text) if first.get("reason") else "",
                "count": len({item_key(r) for r in members}),
                "ops": len(members),
                "digest": digest(members),
                "guided": all(r.get("status") == "guided" for r in members),
                "item_keys": sorted({item_key(r) for r in members}),
                "critical": sum(1 for r in members if r.get("priority") == "critical"),
                "decisions": common_decisions(members, reason_text),
                "example": first.get("title"),
                "destination_group": first.get("destination_group"),
                # What the decision's title names (never parsed out of its label).
                "access_mapping": bool(first.get("access_mapping")),
                "role": first.get("fabric_role"),
                "destination_label": first.get("destination_label"),
                # Why some people it names have no name (Microsoft Graph's reason).
                "unnamed": {
                    pid: why
                    for r in members
                    for pid, why in (r.get("principal_problems") or {}).items()
                },
                # The operations themselves, for the item rows (never sent as is).
                "_members": members,
            }
        )
    order = {s: i for i, s in enumerate(STAGES)}
    result.sort(
        key=lambda d: (
            order.get(d["stage"], 99),
            -d["critical"],
            -d["count"],
            d["label"],
        )
    )
    return result


def progress(rows: List[Dict[str, Any]]) -> Dict[str, int]:
    """Items with every required decision resolved, of the items still in the plan.

    Computed from the current rows each time (it can go down when a change reopens
    work), not from the most that was ever open."""

    items: Dict[str, bool] = {}
    for row in rows:
        if row["queue"] == "hidden":
            continue
        key = item_key(row)
        open_ = is_open_decision(row)
        items[key] = items.get(key, False) or open_
    return {
        "items": len(items),
        "open": sum(1 for v in items.values() if v),
        "resolved": sum(1 for v in items.values() if not v),
    }
