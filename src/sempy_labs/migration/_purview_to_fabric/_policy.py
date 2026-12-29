"""Policy: rules that decide, from versioned profiles (data, never code).

A *profile* is a named, versioned YAML or JSON file shipped in ``profiles/`` (or
imported). It holds *rules*, *mappings* and an optional *structure* (the target
architecture template). The *policy* of a migration is one adopted profile (pinned by
id, version and hash) with the person's edits (rules switched off or on, parameters,
outcomes) and the person's own rules, recorded as one ordinary decision
(``policy|active`` / ``policy``), so it is versioned, attributed and undoable.

A rule is a sentence: *when* facts about an operation, a source group or a governance
concept hold, *then* an action, with an *outcome*:

``settle``  records its decisions and marks ready work "settled by policy", so the
            person approves it with one action ("Approve settled by policy");
``decide``  records its decisions; the work is approved like any other;
``ask``     records nothing and keeps the work for the person, with the rule's reason;
``defer``   records a review status *deferred* (kept, ready to migrate later);
``hide``    records a review status *excluded* (intentionally out of scope; always
            counted and showable).

Rules decide; they never approve or execute. Their outcomes are inputs to planning, so
every safety invariant of planning and execution still applies (a rule cannot unblock
anything). Precedence per ``(subject, aspect)``: the person's own decision, then the
person's rules, then the profile's rules, then the built-in recommender; inside a layer
a higher priority wins, then the more specific rule, then file order. Two rules of the
same rank giving different values are a *conflict*: the first applies and the conflict
is reported. An op's outcome is the most restrictive of the rules that apply to it
(hide > defer > ask > decide > settle), so an *ask* always beats a *settle*.

Rule outcomes are *derived decisions*: a pure function of the inventory, the Fabric
reads and the policy decision. They are not written as one decision record per
operation; :class:`~_planning.Decisions` reads them as a lower layer under the person's
records (``virtual`` records, whose provenance names the rule and profile), and every
planned operation carries ``policy`` (outcome, rule, profile) in its saved plan
revision. A person's decision on the same aspect always wins ("Make exception"); the
value :data:`POLICY_RESET` hands the aspect back to the policy ("Reset to policy").
"""

import fnmatch
import gc
import hashlib
import json
import os
import re
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric import _contract as contract

SCHEMA = "p2f-policy/1"
SUBJECT = "policy|active"
ASPECT = "policy"
# A person's decision with this value hands the aspect back to the policy.
POLICY_RESET = {"use_policy": True}
# The person's per-item exception to a rule's outcome (an ask or a settle).
EXCEPTION = "policy_exception"

OUTCOMES = ("settle", "decide", "ask", "defer", "hide")
OUTCOME_TEXT = {
    "settle": "Approve automatically",
    "decide": "Decide, I'll approve",
    "ask": "Ask me",
    "defer": "Defer",
    "hide": "Hide",
}
STRENGTH = {"settle": 0, "decide": 1, "ask": 2, "defer": 3, "hide": 4}
STAGES = ("structure", "landing", "content", "triage")
LAYERS = ("mine", "profile")
CONFIDENCES = ("high", "medium", "low")
MAX_RULES = 500
MAX_PROFILE_BYTES = 256 * 1024
# Above this many operations "Approve settled by policy" needs an explicit confirmation
# (AC-11.2, AC-79.1).
CONFIRM_OVER = 500

# Facts a rule can match, with the type the policy editor offers for them.
FACTS: Dict[str, Tuple[str, str]] = {
    "type": ("text", "What it is (domain, shortcut, mirror, description, ...)"),
    "kind": ("text", "Operation kind"),
    "aspect": ("text", "The open decision (reuse, connection, grant, ...)"),
    "status": ("text", "Plan status (ready, needs_decision, blocked, ...)"),
    "disposition": ("text", "Coverage disposition"),
    "recommended": ("bool", "Has a recommendation"),
    "confidence": ("text", "The recommender's confidence (high, medium, low)"),
    "source": ("text", "Purview source (display name)"),
    "source_family": (
        "text",
        "Purview source, as a key (adls_gen2, azure_sql_database, ...)",
    ),
    "source_type": ("text", "Purview asset type"),
    "account": ("text", "Storage account or server"),
    "collection": ("text", "Purview collection"),
    "collection_path": ("text", "Purview collection path (a/b/c)"),
    "domain": ("text", "Governance domain (or the Fabric domain it maps to)"),
    "domain_level": ("number", "Governance domain level (1 = top)"),
    "domain_status": ("text", "Governance domain status"),
    "name": ("text", "Name"),
    "qualified_name": ("text", "Qualified name"),
    "exists_in_fabric": ("bool", "The Fabric target already exists"),
    "fabric_value_empty": (
        "bool",
        "The Fabric value (description, label, tags) is empty",
    ),
    "on_mirror": ("bool", "Metadata of a mirrored database"),
    "label": ("text", "Sensitivity label of the source"),
    "label_priority": ("number", "Sensitivity label priority"),
    "highly_confidential": ("bool", "Labelled Highly Confidential or above"),
    "curated": (
        "bool",
        "Has a description, owner, label, term, classification or data product",
    ),
    "has_owner": ("bool", "Has an owner or expert"),
    "has_description": ("bool", "Has a description"),
    "has_term": ("bool", "Has a glossary term"),
    "certified": ("bool", "Certified or approved in Purview"),
    "age_days": (
        "number",
        "Days Purview had not updated or scanned it when the inventory was read",
    ),
    "deleted": ("bool", "Soft-deleted in Purview"),
    "empty": ("bool", "An empty container or table"),
    "system_object": (
        "bool",
        "A system object (sys, INFORMATION_SCHEMA, _delta_log, ...)",
    ),
    "duplicate": ("bool", "The same qualified name appears more than once"),
    "group_size": ("number", "Items in its source group (card)"),
    "creates_workspace": ("bool", "Plans a new workspace"),
    "connection_found": (
        "bool",
        "A Fabric connection matches its endpoint (unknown when not read)",
    ),
    "guided_steps": ("bool", "Has steps to do by hand (guided work)"),
    "concept": ("text", "Governance concept (glossary_term, cde, classification, ...)"),
    "governance_role": ("text", "Exact source governance role of an access mapping"),
    "fabric_role": ("text", "Proposed Fabric domain or workspace role"),
    "access_target": ("text", "Exact target name for a governance access decision"),
    "item_count": ("number", "Items of the concept"),
}
OPERATORS = ("not", "glob", "contains", "tokens", "min", "max", "in")
ACTIONS = (
    "accept",
    "choice",
    "value",
    "review",
    "assign",
    "wave",
    "priority",
    "confidence",
    "destination",
    "note",
    "task",
)
# Actions that record decisions on what is planned (not only organize or annotate it).
_DECIDING = ("accept", "choice", "value", "destination")
# Facts whose value a deciding action may change: a deciding rule cannot match on them,
# or applying it could stop it from matching (and its decision would flip back).
_UNSTABLE = ("status",)
# Rule fields any profile or person may set.
RULE_FIELDS = (
    "id",
    "title",
    "outcome",
    "stage",
    "priority",
    "enabled",
    "safety",
    "when",
    "then",
    "confidence",
    "rationale",
    "refs",
    "params",
)
PROFILE_FIELDS = (
    "schema",
    "id",
    "name",
    "version",
    "publisher",
    "description",
    "extends",
    "structure",
    "mappings",
    "rules",
    "overrides",
    "refs",
    "checks",
)
# What a profile may change of a rule it inherits, by its id (``overrides``).
OVERRIDE_FIELDS = ("outcome", "enabled", "params", "confidence", "safety", "priority")
_ID = re.compile(r"^[a-z0-9][a-z0-9\-]{1,79}$")
_SEMVER = re.compile(r"^\d+\.\d+\.\d+$")
_PLACEHOLDER = re.compile(r"\{([a-z_]+)\}")
PLACEHOLDERS = (
    "domain",
    "source",
    "source_family",
    "account",
    "collection",
    "stage",
    "name",
)
# Governance concepts the policy can defer (the coming-later list, and what has no
# Fabric destination by design: coexist or redesign).
CONCEPTS = {
    "glossary_term": "glossary_terms",
    "classification": "classifications",
    "data_product": "data_products",
    "cde": "critical_data_elements",
    "objective": "objective",
    "data_quality": "data_quality",
    "access_policy": "policy",
}
# Capabilities a deferral can wait for (v1: a static list in the package).
CAPABILITIES = {
    "fabric_glossary": False,
    "fabric_data_products": False,
    "fabric_cde": False,
    "fabric_classifications": False,
}
_SYSTEM_SCHEMAS = ("sys", "information_schema", "cdc")
_SYSTEM_NAME = re.compile(r"^(__.*|msreplication.*|dtproperties|\$.*|\..*)$", re.I)


class PolicyError(ValueError):
    """An invalid profile, rule or policy; ``reasons`` lists every problem found."""

    def __init__(self, reasons: List[str]):
        self.reasons = list(reasons)
        super().__init__("; ".join(self.reasons))


# ---------------------------------------------------------------------------------------
# Profiles: files, validation, inheritance
# ---------------------------------------------------------------------------------------
def profile_dir() -> str:
    return os.path.join(os.path.dirname(os.path.abspath(__file__)), "profiles")


def parse(text: str) -> Dict[str, Any]:
    """A profile from YAML or JSON text (untrusted: size-limited, safe-loaded)."""

    if len(text.encode("utf-8")) > MAX_PROFILE_BYTES:
        raise PolicyError([f"A profile is at most {MAX_PROFILE_BYTES // 1024} KB."])
    stripped = text.lstrip()
    try:
        if stripped.startswith("{"):
            data = json.loads(text)
        else:
            import yaml

            data = yaml.safe_load(text)
    except Exception as exc:  # noqa: BLE001 - any parse error is the same answer
        raise PolicyError([f"The profile is not valid YAML or JSON: {exc}"])
    if not isinstance(data, dict):
        raise PolicyError(["A profile is a mapping (schema, id, name, version, ...)."])
    return data


_SHIPPED: Optional[Dict[str, Dict[str, Any]]] = None


def shipped() -> Dict[str, Dict[str, Any]]:
    """The profiles in the package, validated and resolved (cached)."""

    global _SHIPPED
    if _SHIPPED is None:
        raw: Dict[str, Dict[str, Any]] = {}
        folder = profile_dir()
        for name in sorted(os.listdir(folder)) if os.path.isdir(folder) else []:
            if not name.endswith((".yaml", ".yml", ".json")):
                continue
            with open(os.path.join(folder, name), encoding="utf-8") as fh:
                data = parse(fh.read())
            raw[str(data.get("id"))] = data
        resolved: Dict[str, Dict[str, Any]] = {}

        def resolve(pid: str, seen: Tuple[str, ...] = ()) -> Dict[str, Any]:
            if pid in resolved:
                return resolved[pid]
            if pid in seen or pid not in raw:
                raise PolicyError(
                    [f"Profile '{pid}' extends an unknown or circular base."]
                )
            data = raw[pid]
            base_ref = data.get("extends")
            base = (
                resolve(str(base_ref).split("@")[0], seen + (pid,))
                if base_ref
                else None
            )
            resolved[pid] = validate(data, base)
            return resolved[pid]

        for pid in raw:
            resolve(pid)
        _SHIPPED = resolved
    return _SHIPPED


def profiles() -> List[Dict[str, Any]]:
    """Summaries of the shipped profiles, Microsoft default first."""

    found = list(shipped().values())
    found.sort(key=lambda p: (p["id"] != "microsoft-default", p["name"].casefold()))
    return [summary(p) for p in found]


# One line per shipped profile for its card. Kept out of the profile files, so the
# profiles' hashes (what an adopted policy pins) do not change.
_ONE_LINE = {
    "microsoft-default": "Today's recommendations as rules; defers glossary terms, "
    "classifications, data products and CDEs.",
    "conservative": "Nothing approved automatically; labels, admins, new workspaces "
    "and guided work are asked.",
    "fast-lift-and-shift": "Fewer stops: uncurated and stale items land, labels apply "
    "where none exist.",
}


def one_line(profile: Dict[str, Any]) -> str:
    """A profile's one-line summary: the shipped line, else its first sentence."""

    found = _ONE_LINE.get(str(profile.get("id") or ""))
    if found:
        return found
    text = " ".join(str(profile.get("description") or "").split())
    first = re.split(r"(?<=[.!?])\s", text, maxsplit=1)[0]
    return first if len(first) <= 120 else first[:117].rstrip() + "\u2026"


def summary(profile: Dict[str, Any]) -> Dict[str, Any]:
    counts = {o: 0 for o in OUTCOMES}
    for rule in profile["rules"]:
        if rule.get("enabled", True):
            counts[rule["outcome"]] += 1
    return {
        "id": profile["id"],
        "name": profile["name"],
        "version": profile["version"],
        "publisher": profile.get("publisher"),
        "description": profile.get("description"),
        "summary": one_line(profile),
        "extends": profile.get("extends"),
        "hash": profile["hash"],
        "rules": len(profile["rules"]),
        "outcomes": counts,
    }


def get_profile(pid: str) -> Dict[str, Any]:
    found = shipped().get(pid)
    if found is None:
        raise PolicyError([f"There is no profile '{pid}'."])
    return found


def _text(value: Any, limit: int) -> str:
    return re.sub(r"[\x00-\x1f]", " ", str(value or ""))[:limit]


def validate(
    data: Dict[str, Any], base: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    """The normalized profile, or ``PolicyError`` listing every reason it is not valid.

    ``base`` is the resolved profile it extends: its rules, mappings and structure are
    inherited, and rules with the same id are replaced.
    """

    reasons: List[str] = []
    if data.get("schema") != SCHEMA:
        reasons.append(f"'schema' must be '{SCHEMA}'.")
    unknown = set(data) - set(PROFILE_FIELDS)
    if unknown:
        reasons.append(f"Unknown profile fields: {', '.join(sorted(unknown))}.")
    pid = str(data.get("id") or "")
    if not _ID.match(pid):
        reasons.append("'id' is lowercase letters, digits and hyphens (2-80).")
    if not _SEMVER.match(str(data.get("version") or "")):
        reasons.append("'version' is MAJOR.MINOR.PATCH, for example 1.0.0.")
    if not str(data.get("name") or "").strip():
        reasons.append("'name' is required.")
    rules_in = data.get("rules") or []
    if not isinstance(rules_in, list):
        reasons.append("'rules' is a list.")
        rules_in = []
    if len(rules_in) > MAX_RULES:
        reasons.append(f"A profile has at most {MAX_RULES} rules.")
    rules: List[Dict[str, Any]] = [dict(r) for r in (base or {}).get("rules") or []]
    by_id = {r["id"]: i for i, r in enumerate(rules)}
    seen = set()
    for n, rule in enumerate(rules_in):
        try:
            clean = validate_rule(rule)
        except PolicyError as exc:
            reasons.extend(f"Rule {n + 1}: {r}" for r in exc.reasons)
            continue
        if clean["id"] in seen:
            reasons.append(f"Rule id '{clean['id']}' is used twice.")
            continue
        seen.add(clean["id"])
        if clean["id"] in by_id:
            rules[by_id[clean["id"]]] = clean
        else:
            by_id[clean["id"]] = len(rules)
            rules.append(clean)
    overrides = data.get("overrides") or {}
    if not isinstance(overrides, dict):
        reasons.append("'overrides' maps rule ids to {outcome, enabled, params, ...}.")
        overrides = {}
    for rid, change in overrides.items():
        at = by_id.get(rid)
        if at is None or not isinstance(change, dict):
            reasons.append(f"'overrides' names no inherited rule '{rid}'.")
            continue
        bad = set(change) - set(OVERRIDE_FIELDS)
        if bad:
            reasons.append(
                f"Override of '{rid}': unknown fields {', '.join(sorted(bad))}."
            )
            continue
        merged = dict(rules[at])
        merged.update(change)
        if "params" in change:
            merged["params"] = dict(
                rules[at].get("params") or {}, **(change["params"] or {})
            )
        try:
            rules[at] = validate_rule(
                {k: v for k, v in merged.items() if k in RULE_FIELDS}
            )
        except PolicyError as exc:
            reasons.extend(f"Override of '{rid}': {r}" for r in exc.reasons)
    mappings: Dict[str, Any] = {}
    try:
        from sempy_labs.migration._purview_to_fabric import _mappings

        mappings = _mappings.merge(
            dict((base or {}).get("mappings") or {}), data.get("mappings") or {}
        )
    except PolicyError as exc:
        reasons.extend(exc.reasons)
    structure = dict((base or {}).get("structure") or {})
    if data.get("structure") is not None:
        from sempy_labs.migration._purview_to_fabric import _template

        problem = _template.validate(data["structure"])
        if problem:
            reasons.append(f"structure: {problem}")
        else:
            structure.update(data["structure"])
    if reasons:
        raise PolicyError(reasons)
    profile = {
        "schema": SCHEMA,
        "id": pid,
        "name": _text(data["name"], 80),
        "version": str(data["version"]),
        "publisher": _text(data.get("publisher"), 80) or None,
        "description": _text(data.get("description"), 600) or None,
        "extends": str(data["extends"]) if data.get("extends") else None,
        "refs": [_text(r, 300) for r in data.get("refs") or []][:20],
        "checks": [c for c in data.get("checks") or [] if isinstance(c, str)][:20],
        "structure": structure,
        "mappings": mappings,
        "rules": rules,
    }
    profile["hash"] = contract.payload_hash(
        {k: v for k, v in profile.items() if k != "hash"}
    )[:16]
    return profile


def validate_rule(rule: Any) -> Dict[str, Any]:
    """A rule's normalized shape, or ``PolicyError`` with every reason."""

    reasons: List[str] = []
    if not isinstance(rule, dict):
        raise PolicyError(["A rule is a mapping (id, title, outcome, when, then)."])
    unknown = set(rule) - set(RULE_FIELDS)
    if unknown:
        reasons.append(f"unknown fields {', '.join(sorted(unknown))}")
    rid = str(rule.get("id") or "")
    if not _ID.match(rid):
        reasons.append("'id' is lowercase letters, digits and hyphens")
    title = _text(rule.get("title"), 200).strip()
    if not title:
        reasons.append("'title' (the sentence) is required")
    outcome = rule.get("outcome")
    if outcome not in OUTCOMES:
        reasons.append(f"'outcome' is one of {', '.join(OUTCOMES)}")
    stage = rule.get("stage") or "triage"
    if stage not in STAGES:
        reasons.append(f"'stage' is one of {', '.join(STAGES)}")
    try:
        priority = int(rule.get("priority") or 0)
    except (TypeError, ValueError):
        priority = 0
        reasons.append("'priority' is a whole number")
    params = rule.get("params") or {}
    if not isinstance(params, dict):
        reasons.append("'params' is a mapping")
        params = {}
    when = rule.get("when") or {}
    if not isinstance(when, dict):
        reasons.append("'when' is a mapping of facts")
        when = {}
    for fact, test in when.items():
        if fact not in FACTS:
            reasons.append(f"unknown fact '{fact}'")
        if isinstance(test, dict):
            bad = set(test) - set(OPERATORS)
            if bad:
                reasons.append(
                    f"unknown operator(s) {', '.join(sorted(bad))} on '{fact}' "
                    f"(use {', '.join(OPERATORS)}; regular expressions are not supported)"
                )
    then = rule.get("then") or {}
    if not isinstance(then, dict):
        reasons.append("'then' is a mapping of actions")
        then = {}
    bad_actions = set(then) - set(ACTIONS)
    if bad_actions:
        reasons.append(f"unknown action(s) {', '.join(sorted(bad_actions))}")
    if any(a in then for a in _DECIDING) and any(f in when for f in _UNSTABLE):
        reasons.append(
            "a rule that decides cannot match on 'status' (deciding changes the status)"
        )
    if outcome in ("defer", "hide") and any(a in then for a in _DECIDING):
        reasons.append("a defer or hide rule records only a review status")
    review = then.get("review")
    if review is not None and (
        not isinstance(review, dict)
        or review.get("status") not in ("deferred", "excluded")
    ):
        reasons.append("'review' is {status: deferred|excluded, until?}")
    dest = then.get("destination")
    if dest is not None:
        if not isinstance(dest, dict) or not dest.get("workspace"):
            reasons.append("'destination' needs a 'workspace' name pattern")
        else:
            for key in ("workspace", "lakehouse"):
                for name in _PLACEHOLDER.findall(str(dest.get(key) or "")):
                    if name not in PLACEHOLDERS:
                        reasons.append(f"unknown placeholder {{{name}}} in {key}")
    if "task" in then and then["task"] not in TASK_KINDS:
        reasons.append(
            "'task' is true (guided steps) or 'connection' (create the missing "
            "connection); an ask keeps it a decision"
        )
    accept = then.get("accept")
    if accept is not None and accept not in ("recommendation", "connection"):
        reasons.append("'accept' is 'recommendation' or 'connection'")
    confidence = str(rule.get("confidence") or "high").casefold()
    if confidence not in CONFIDENCES:
        reasons.append("'confidence' is high, medium or low")
    if reasons:
        raise PolicyError(reasons)
    return {
        "id": rid,
        "title": title,
        "outcome": outcome,
        "stage": stage,
        "priority": priority,
        "enabled": bool(rule.get("enabled", True)),
        "safety": bool(rule.get("safety", False)),
        "when": when,
        "then": then,
        "confidence": confidence,
        "rationale": _text(rule.get("rationale"), 600) or None,
        "refs": [_text(r, 300) for r in rule.get("refs") or []][:10],
        "params": params,
    }


# ---------------------------------------------------------------------------------------
# The policy decision
# ---------------------------------------------------------------------------------------
def adopt(pid: str, previous: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """The policy value that adopts a shipped profile, keeping the person's own rules
    (and their edits of rules the new profile still has)."""

    profile = get_profile(pid)
    previous = previous or {}
    ids = {r["id"] for r in profile["rules"]}
    edits = {k: v for k, v in (previous.get("edits") or {}).items() if k in ids}
    return {
        "profile": {
            "id": profile["id"],
            "version": profile["version"],
            "hash": profile["hash"],
            "name": profile["name"],
            # The pinned profile itself: a later version of the package never changes
            # what was adopted until the person adopts the update (AC-92.16).
            "snapshot": snapshot(profile),
        },
        "edits": edits,
        "user_rules": list(previous.get("user_rules") or []),
        "mappings": dict(previous.get("mappings") or {}),
    }


def snapshot(profile: Dict[str, Any]) -> Dict[str, Any]:
    """A resolved profile as stored with the policy (it validates again on load)."""

    return {k: v for k, v in profile.items() if k != "hash"}


def pinned(ref: Dict[str, Any]) -> Dict[str, Any]:
    """The profile a policy pinned: its stored snapshot (validated again as untrusted
    data), else the shipped profile of that id."""

    stored = (ref or {}).get("snapshot")
    if isinstance(stored, dict):
        stored_hash = contract.payload_hash(
            {k: v for k, v in stored.items() if k != "hash"}
        )[:16]
        # Validate adds defaults introduced by newer packages. Integrity belongs to
        # the saved document, not its projection through today's normalizer.
        if ref.get("hash") and ref["hash"] != stored_hash:
            raise PolicyError(
                [
                    f"The stored profile '{ref.get('id')}' does not match its pinned hash."
                ]
            )
        return validate(stored)
    return get_profile(str((ref or {}).get("id")))


# Fields that only word a rule or profile: changing them changes no outcome.
_WORDING = ("title", "rationale", "refs", "description", "name", "publisher", "checks")


def _semver(version: Any) -> Tuple[int, ...]:
    parts = [int(x) for x in re.findall(r"\d+", str(version or ""))[:3]]
    return tuple(parts + [0] * (3 - len(parts)))


def _behavior(profile: Dict[str, Any]) -> str:
    """What a profile does, without its wording (titles, rationale, references)."""

    rules = [
        {k: v for k, v in r.items() if k not in _WORDING}
        for r in profile.get("rules") or []
    ]
    body = {
        k: v
        for k, v in profile.items()
        if k not in _WORDING + ("hash", "rules", "version")
    }
    return json.dumps({"rules": rules, "profile": body}, sort_keys=True, default=str)


def update_of(ref: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """The shipped update of a pinned profile, or None. A newer shipped version is an
    update; the same version is one only when its rules behave differently (a wording
    edit is not); an older one never is. ``PolicyError`` when no longer shipped."""

    shipped = get_profile(str(ref.get("id")))
    if shipped["hash"] == ref.get("hash"):
        return None
    mine, theirs = _semver(ref.get("version")), _semver(shipped["version"])
    if theirs > mine:
        return {"version": shipped["version"], "hash": shipped["hash"]}
    if theirs < mine:
        return None
    try:
        before = pinned(ref)
    except PolicyError:
        before = None
    stored = ref.get("snapshot")
    if (
        isinstance(stored, dict)
        and before is not None
        and _behavior(stored) == _behavior(shipped)
    ):
        return None
    return {
        "version": shipped["version"],
        "hash": shipped["hash"],
        "same_version": True,
    }


def validate_policy(value: Any) -> Dict[str, Any]:
    """A policy value's normalized shape (``PolicyError`` when invalid)."""

    if not isinstance(value, dict):
        raise PolicyError(["The policy is a mapping (profile, edits, user_rules)."])
    reasons: List[str] = []
    ref = value.get("profile") or {}
    profile = None
    if ref:
        try:
            profile = pinned(ref)
        except PolicyError as exc:
            reasons.extend(exc.reasons)
    user = []
    for n, rule in enumerate(value.get("user_rules") or []):
        try:
            user.append(validate_rule(rule))
        except PolicyError as exc:
            reasons.extend(f"My rule {n + 1}: {r}" for r in exc.reasons)
    ids = {r["id"] for r in (profile or {}).get("rules") or []}
    edits = {}
    for rid, edit in (value.get("edits") or {}).items():
        if rid not in ids or not isinstance(edit, dict):
            continue
        clean = {}
        if "enabled" in edit:
            clean["enabled"] = bool(edit["enabled"])
        if edit.get("outcome") is not None:
            if edit["outcome"] not in OUTCOMES:
                reasons.append(
                    f"Rule '{rid}': outcome must be one of {', '.join(OUTCOMES)}."
                )
            clean["outcome"] = edit["outcome"]
        if isinstance(edit.get("params"), dict):
            clean["params"] = edit["params"]
        edits[rid] = clean
    mappings = value.get("mappings") or {}
    if mappings:
        from sempy_labs.migration._purview_to_fabric import _mappings

        try:
            _mappings.merge({}, mappings)
        except PolicyError as exc:
            reasons.extend(exc.reasons)
    if reasons:
        raise PolicyError(reasons)
    clean = {
        "profile": dict(ref) if ref else None,
        "edits": edits,
        "user_rules": user,
        "mappings": dict(mappings),
    }
    if isinstance(value.get("imported"), dict):
        clean["imported"] = {
            k: _text(value["imported"].get(k), 80) for k in ("id", "version", "name")
        }
    return clean


class Policy:
    """The effective policy: the profile with the person's edits and rules, compiled."""

    def __init__(
        self, value: Optional[Dict[str, Any]], profile: Optional[Dict[str, Any]] = None
    ):
        self.value = value or {}
        ref = self.value.get("profile") or {}
        self.profile = profile or (pinned(ref) if ref.get("id") else None)
        from sempy_labs.migration._purview_to_fabric import _mappings

        self.mappings = _mappings.merge(
            (self.profile or {}).get("mappings") or {}, self.value.get("mappings") or {}
        )
        self.rules: List[Dict[str, Any]] = []
        order = 0
        edits = self.value.get("edits") or {}
        for rule in self.value.get("user_rules") or []:
            self.rules.append(_effective(validate_rule(rule), "mine", order, {}))
            order += 1
        for rule in (self.profile or {}).get("rules") or []:
            self.rules.append(
                _effective(rule, "profile", order, edits.get(rule["id"]) or {})
            )
            order += 1
        self.active = [r for r in self.rules if r["enabled"]]
        self.buckets: Dict[str, List[Dict[str, Any]]] = {}
        for rule in self.active:
            for kind in _types_of(rule["when"]):
                self.buckets.setdefault(kind, []).append(rule)
        # Facts the active rules read (conditions and placeholders); only these are
        # computed per operation (NFR-10).
        needed = set()
        for rule in self.active:
            needed.update(rule["when_eff"])
            for text in _strings(rule["then_eff"]):
                needed.update(_PLACEHOLDER.findall(text))
            if rule["then_eff"].get("wave") in ("pilot", "by_label"):
                needed.update(("domain", "label", "highly_confidential"))
            if rule["then_eff"].get("accept") == "connection":
                needed.update(("source", "account"))
        self.needed = frozenset(needed)
        self._sorted: Dict[str, List[Dict[str, Any]]] = {}
        self.hash = contract.payload_hash(
            {
                "profile": (self.profile or {}).get("hash"),
                "value": self.value,
            }
        )[:16]

    @property
    def label(self) -> str:
        if not self.profile:
            return "My rules"
        return f"{self.profile['name']} {self.profile['version']}"

    @property
    def ref(self) -> str:
        if not self.profile:
            return "mine"
        return f"{self.profile['id']}@{self.profile['version']}"

    def candidates(self, kind: str) -> List[Dict[str, Any]]:
        """The rules that can match a row of this type, best rank first."""

        found = self._sorted.get(kind)
        if found is None:
            found = sorted(
                self.buckets.get(kind, []) + self.buckets.get("*", []),
                key=lambda r: (tuple(-x for x in r["rank"]), r["order"]),
            )
            self._sorted[kind] = found
        return found


def _strings(value: Any):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for v in value.values():
            yield from _strings(v)
    elif isinstance(value, list):
        for v in value:
            yield from _strings(v)


def _types_of(when: Dict[str, Any]) -> List[str]:
    test = when.get("type")
    if isinstance(test, str):
        return [test]
    if isinstance(test, list) and test and all(isinstance(t, str) for t in test):
        return list(test)
    return ["*"]


def _effective(
    rule: Dict[str, Any], layer: str, order: int, edit: Dict[str, Any]
) -> Dict[str, Any]:
    params = dict(rule.get("params") or {}, **(edit.get("params") or {}))
    outcome = edit.get("outcome") or rule["outcome"]
    when = _substitute(rule["when"], params)
    then = _substitute(rule["then"], params)
    return dict(
        rule,
        layer=layer,
        order=order,
        outcome=outcome,
        enabled=edit.get("enabled", rule.get("enabled", True)),
        edited=bool(edit),
        params=params,
        when_eff=when,
        then_eff=then,
        tests=_compile(when),
        rank=(1 if layer == "mine" else 0, rule["priority"], len(when)),
    )


def _substitute(value: Any, params: Dict[str, Any]) -> Any:
    if isinstance(value, str) and value.startswith("$") and value[1:] in params:
        return params[value[1:]]
    if isinstance(value, dict):
        return {k: _substitute(v, params) for k, v in value.items()}
    if isinstance(value, list):
        return [_substitute(v, params) for v in value]
    return value


# ---------------------------------------------------------------------------------------
# Matching
# ---------------------------------------------------------------------------------------
def _norm(value: Any) -> Any:
    return value.casefold() if isinstance(value, str) else value


def _tokens(value: Any) -> set:
    return set(t for t in re.split(r"[^a-z0-9]+", str(value or "").casefold()) if t)


def _test(spec: Any) -> Callable[[Any], bool]:
    """A predicate for one fact. An unknown fact value (None) never matches, except
    under ``not`` of a value test, which is also not a match: unknown is not absent."""

    if isinstance(spec, dict):
        parts = []
        for op, arg in spec.items():
            if op == "not":
                inner = _test(arg)
                parts.append(lambda v, f=inner: v is not None and not f(v))
            elif op == "in":
                wanted = {_norm(a) for a in (arg if isinstance(arg, list) else [arg])}
                parts.append(lambda v, w=wanted: v is not None and _norm(v) in w)
            elif op == "glob":
                pats = [
                    str(a).casefold() for a in (arg if isinstance(arg, list) else [arg])
                ]
                parts.append(
                    lambda v, p=pats: v is not None
                    and any(fnmatch.fnmatchcase(str(v).casefold(), x) for x in p)
                )
            elif op == "contains":
                subs = [
                    str(a).casefold() for a in (arg if isinstance(arg, list) else [arg])
                ]
                parts.append(
                    lambda v, s=subs: v is not None
                    and any(x in str(v).casefold() for x in s)
                )
            elif op == "tokens":
                words = {
                    str(a).casefold() for a in (arg if isinstance(arg, list) else [arg])
                }
                parts.append(lambda v, w=words: v is not None and bool(_tokens(v) & w))
            elif op == "min":
                parts.append(
                    lambda v, a=arg: isinstance(v, (int, float))
                    and not isinstance(v, bool)
                    and v >= float(a)
                )
            elif op == "max":
                parts.append(
                    lambda v, a=arg: isinstance(v, (int, float))
                    and not isinstance(v, bool)
                    and v <= float(a)
                )
        return lambda v, ps=parts: all(p(v) for p in ps)
    if isinstance(spec, list):
        wanted = frozenset(_norm(a) for a in spec)
        return lambda v: (
            v in wanted
            if v.__class__ is not str
            else (v in wanted or v.casefold() in wanted)
        )
    if isinstance(spec, bool):
        return lambda v: v is spec
    wanted = _norm(spec)
    if isinstance(wanted, str):
        return lambda v: v == wanted or (v.__class__ is str and v.casefold() == wanted)
    return lambda v: v is not None and v == wanted


# Facts computed on first read, most expensive last: a rule's cheap conditions are
# tested first, so most rules fail before an expensive fact is computed (NFR-10).
_COST = {
    "curated": 1,
    "has_owner": 1,
    "has_description": 1,
    "has_term": 1,
    "source_type": 1,
    "name": 1,
    "qualified_name": 1,
    "source": 2,
    "source_family": 2,
    "account": 2,
    "deleted": 2,
    "duplicate": 2,
    "certified": 2,
    "label": 3,
    "label_priority": 3,
    "highly_confidential": 3,
    "age_days": 3,
    "system_object": 3,
    "collection": 4,
    "collection_path": 4,
    "domain": 4,
    "empty": 4,
}


def _compile(when: Dict[str, Any]) -> List[Tuple[str, Callable[[Any], bool]]]:
    tests = [(fact, _test(spec)) for fact, spec in when.items()]
    return sorted(tests, key=lambda ft: _COST.get(ft[0], 0))


def matches(rule: Dict[str, Any], facts: Dict[str, Any]) -> bool:
    if not isinstance(facts, Facts):
        facts = Facts.of(facts)
    for fact, test in rule["tests"]:
        if not test(facts[fact]):
            return False
    return True


# ---------------------------------------------------------------------------------------
# Facts
# ---------------------------------------------------------------------------------------
_TYPES = {
    "create_domain": "domain",
    "reuse_domain": "domain",
    "set_domain_description": "domain_description",
    "assign_domain_role": "domain_admins",
    "assign_workspace_role": "workspace_access",
    "set_domain_certifiers": "domain_certifiers",
    "set_domain_default_label": "domain_default_label",
    "assign_workspace_domain": "workspace_domain",
    "create_workspace": "workspace",
    "create_lakehouse": "lakehouse",
    "set_item_description": "description",
    "create_tag": "tag",
    "reuse_tag": "tag",
    "apply_item_tags": "item_tags",
    "set_item_label": "label",
    "create_shortcut": "shortcut",
    "reuse_shortcut": "shortcut",
    "create_mirror": "mirror",
    "reuse_mirror": "mirror",
    "update_mirror_tables": "mirror",
    "start_mirror": "mirror",
    "guided_landing": "guided",
    "guided_sources": "guided",
    "guided_work": "guided",
}


def type_of(kind: Optional[str]) -> str:
    return _TYPES.get(str(kind or ""), str(kind or "other"))


_HOST = re.compile(r"^[a-z][a-z0-9+.\-]*://(?:[^@/]*@)?([^./:?#]+)", re.I)


def _host(qualified_name: str) -> Optional[str]:
    """The account or server of a qualified name, as ``_queues.host_of`` reads it."""

    found = _HOST.match(qualified_name)
    if found:
        return found.group(1) or None
    from sempy_labs.migration._purview_to_fabric._queues import host_of

    return host_of(qualified_name)


def slug_key(value: Any) -> str:
    return re.sub(r"[^a-z0-9]+", "_", str(value or "").casefold()).strip("_")


def _epoch_days(value: Any, now: float) -> Optional[float]:
    if value in (None, ""):
        return None
    try:
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            seconds = value / 1000.0 if value > 1e11 else float(value)
        else:
            from datetime import datetime

            text = str(value).replace("Z", "+00:00")
            if text.isdigit():
                number = float(text)
                seconds = number / 1000.0 if number > 1e11 else number
            else:
                seconds = datetime.fromisoformat(text).timestamp()
    except (ValueError, TypeError, OverflowError):
        return None
    return max(0.0, (now - seconds) / 86400.0)


def epoch_of(value: Any) -> Optional[float]:
    """Seconds since the epoch of an ISO time (None when it cannot be read)."""

    if value in (None, ""):
        return None
    try:
        from datetime import datetime

        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except (ValueError, TypeError, OverflowError):
        return None


class FactContext:
    """What facts are computed from, read once per evaluation: the inventory, the
    Fabric labels, curation signals, and (optionally) destination recommendations."""

    def __init__(
        self,
        planner: Any,
        labels: Optional[List[Dict[str, Any]]] = None,
        curation: Optional[Callable[[Dict[str, Any]], Dict[str, Any]]] = None,
        destinations: Optional[Dict[str, Dict[str, Any]]] = None,
        now: Optional[float] = None,
    ):
        self.planner = planner
        self.assets = getattr(planner, "assets", {}) or {}
        self.by_key = getattr(planner, "by_key", {}) or {}
        self.now = now if now is not None else time.time()
        self.curation = curation
        self.destinations = destinations or {}
        self.labels = {
            str(lb.get("id")).casefold(): lb for lb in labels or [] if lb.get("id")
        }
        hc = [
            lb.get("priority")
            for lb in labels or []
            if "highly confidential" in str(lb.get("name") or "").casefold()
            and isinstance(lb.get("priority"), (int, float))
        ]
        self.hc_priority = min(hc) if hc else None
        names: Dict[str, int] = {}
        for asset in self.assets.values():
            qn = str(asset.get("qualified_name") or "").casefold()
            if qn:
                names[qn] = names.get(qn, 0) + 1
        self.qn_counts = names
        self._parents: Optional[set] = None
        self._domain_names = {
            o["object_key"]: o.get("name")
            for o in self.by_key.values()
            if o.get("object_type") == "governance_domain"
        }
        self._domain_cache: Dict[str, Optional[str]] = {}
        self._groups: Dict[str, int] = {}
        self._asset_memo: Dict[str, Dict[str, Any]] = {}
        self._combined: Dict[Any, Any] = {}
        self._more: Dict[Tuple[str, ...], List[Dict[str, Any]]] = {}
        self.need: Optional[frozenset] = None

    def asset_of(self, op: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        for key in op.get("source_keys") or []:
            found = self.assets.get(key) or self.by_key.get(key)
            if found is not None:
                return found
        return None

    def has_children(self, qn: str) -> Optional[bool]:
        """Whether the inventory holds assets below ``qn``; None (unknown) when the scan
        of its account read nothing below container level, so a missing child is no
        evidence of an empty container (AC-92.11)."""

        if self._parents is None:
            parents = set()
            deep = set()
            for asset in self.assets.values():
                name = str(asset.get("qualified_name") or "").rstrip("/").casefold()
                scheme, _, rest = name.partition("://")
                if rest.count("/") >= 2:
                    deep.add(scheme + "://" + rest.split("/", 1)[0])
                while "/" in name:
                    name = name.rsplit("/", 1)[0]
                    if name in parents:
                        break
                    parents.add(name)
            self._parents = parents
            self._deep = deep
        name = qn.rstrip("/").casefold()
        if name in self._parents:
            return True
        scheme, _, rest = name.partition("://")
        return False if scheme + "://" + rest.split("/", 1)[0] in self._deep else None

    def domain_of(self, key: str) -> Optional[str]:
        if key not in self._domain_cache:
            name = None
            related = getattr(self.planner, "_asset_domains", None)
            if callable(related):
                try:
                    found = related(key)
                except Exception:  # noqa: BLE001 - a missing view is an unknown domain
                    found = []
                names = sorted({self._domain_names.get(k) or k for k in found})
                name = names[0] if len(names) == 1 else None
            self._domain_cache[key] = name
        return self._domain_cache[key]

    def label_facts(self, asset: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        if asset is None:
            return {"label": None, "label_priority": None, "highly_confidential": None}
        from sempy_labs.migration._purview_to_fabric._planning import source_label_of

        global_id, local = source_label_of(asset)
        if not global_id:
            return {
                "label": local,
                "label_priority": None,
                # Unlabelled is known not to be Highly Confidential only when labels are read.
                "highly_confidential": False if self.hc_priority is not None else None,
            }
        found = self.labels.get(global_id.casefold()) or {}
        priority = found.get("priority")
        return {
            "label": found.get("name") or global_id,
            "label_priority": priority,
            "highly_confidential": (
                priority >= self.hc_priority
                if isinstance(priority, (int, float)) and self.hc_priority is not None
                else None
            ),
        }


_SOURCES: Dict[Tuple[str, str, bool], Tuple[str, str]] = {}


def _f_source(asset, ctx, qn, payload, attributes):
    from sempy_labs.migration._purview_to_fabric._coverage import source_for_type

    if asset.get("source"):
        return {"source": asset["source"], "source_family": slug_key(asset["source"])}
    asset_type = str(asset.get("source_type") or payload.get("typeName") or "")
    # The source depends on the type, the host and (for Databricks) the Hive catalog.
    scheme, _, rest = qn.partition("://")
    key = (asset_type, scheme + "://" + rest.split("/", 1)[0], "hive" in qn.casefold())
    found = _SOURCES.get(key)
    if found is None:
        source = source_for_type(asset_type, qn)
        found = (source, slug_key(source))
        if len(_SOURCES) < 50_000:
            _SOURCES[key] = found
    return {"source": found[0], "source_family": found[1]}


def _f_account(asset, ctx, qn, payload, attributes):
    return {"account": _host(qn) if qn else None}


def _f_age(asset, ctx, qn, payload, attributes):
    ages = [
        a
        for a in (
            _epoch_days(x, ctx.now)
            for x in (
                payload.get("updateTime"),
                attributes.get("modifiedTime"),
                attributes.get("lastModifiedTime"),
                attributes.get("lastAltered"),
            )
        )
        if a is not None
    ]
    return {"age_days": round(min(ages), 1) if ages else None}


def _f_deleted(asset, ctx, qn, payload, attributes):
    status = str(payload.get("status") or "").upper()
    soft = attributes.get("softDeletedState")
    if not status:
        return {"deleted": None}
    return {
        "deleted": status == "DELETED"
        or bool(
            soft and str(soft).casefold() not in ("false", "none", "notdeleted", "0")
        )
    }


def _f_empty(asset, ctx, qn, payload, attributes):
    rows = attributes.get("tableRows")
    if rows is None:
        rows = attributes.get("rowCount")
    if isinstance(rows, (int, float)) and not isinstance(rows, bool):
        return {"empty": rows == 0}
    asset_type = str(asset.get("source_type") or payload.get("typeName") or "")
    if re.search(r"(container|filesystem|schema|database|bucket)", asset_type, re.I):
        children = ctx.has_children(qn) if qn else None
        return {"empty": None if children is None else not children}
    return {"empty": None}


_SYSTEM_HINT = re.compile(r"sys|information_schema|cdc|_delta_log|/\$|/\.")


def _f_system(asset, ctx, qn, payload, attributes):
    name = str(asset.get("name") or attributes.get("name") or "")
    low = qn.casefold()
    if not name.startswith(
        ("__", "$", ".", "MS", "ms", "dt")
    ) and not _SYSTEM_HINT.search(low):
        return {"system_object": False}
    segments = [s for s in re.split(r"[/\\]", qn.split("://", 1)[-1]) if s]
    return {
        "system_object": bool(
            _SYSTEM_NAME.match(name)
            or any(s.casefold() in _SYSTEM_SCHEMAS for s in segments[1:])
            or any(s == "_delta_log" or s.startswith(("$", ".")) for s in segments[1:])
        )
    }


def _f_duplicate(asset, ctx, qn, payload, attributes):
    return {"duplicate": ctx.qn_counts.get(qn.casefold(), 0) > 1 if qn else None}


def _f_certified(asset, ctx, qn, payload, attributes):
    certified: Optional[bool] = None
    for flag in ("certified", "endorsed", "isCertified"):
        if flag in payload or flag in attributes:
            certified = bool(payload.get(flag) or attributes.get(flag))
    uc_status = str(payload.get("status") or "")
    if asset.get("experience") == "unified_catalog" and uc_status:
        certified = uc_status.casefold() in ("published", "approved", "certified")
    return {"certified": certified}


def _f_collection(asset, ctx, qn, payload, attributes):
    collection_id = payload.get("collectionId")
    planner = ctx.planner
    return {
        "collection": (
            planner.collection_name(collection_id)
            if collection_id and hasattr(planner, "collection_name")
            else collection_id
        ),
        "collection_path": _collection_path(planner, collection_id),
    }


def _f_domain(asset, ctx, qn, payload, attributes):
    key = asset.get("object_key")
    return {"domain": ctx.domain_of(key) if key else None}


def _f_label(asset, ctx, qn, payload, attributes):
    return ctx.label_facts(asset)


def _f_cheap(asset, ctx, qn, payload, attributes):
    """Facts most rules read, computed together once per asset."""

    found = _f_deleted(asset, ctx, qn, payload, attributes)
    found.update(_f_system(asset, ctx, qn, payload, attributes))
    found.update(_f_duplicate(asset, ctx, qn, payload, attributes))
    found.update(_f_certified(asset, ctx, qn, payload, attributes))
    return found


_CHEAP = ("deleted", "system_object", "duplicate", "certified")


def _all_of(values):
    """True when every value is True; False at the first False (no more are read);
    otherwise unknown."""

    seen, unknown = False, False
    for v in values:
        if v is False:
            return False
        seen = True
        unknown = unknown or v is not True
    return None if unknown or not seen else True


def _any_of(values):
    """True at the first True (no more are read); False when every value is False;
    otherwise unknown."""

    seen, unknown = False, False
    for v in values:
        if v is True:
            return True
        seen = True
        unknown = unknown or v is not False
    return None if unknown or not seen else False


def _asset_fact(asset: Dict[str, Any], ctx: Any, key: str) -> Any:
    """One fact of one asset, from (and into) the per-asset memo."""

    memo_key = asset.get("object_key")
    memo = ctx._asset_memo.get(memo_key) if memo_key is not None else None
    if memo is None:
        payload = asset.get("payload") or {}
        attributes = payload.get("attributes") or {}
        memo = {
            "source_type": str(
                asset.get("source_type") or payload.get("typeName") or ""
            ),
            "name": str(asset.get("name") or attributes.get("name") or ""),
            "qualified_name": str(
                asset.get("qualified_name") or attributes.get("qualifiedName") or ""
            ),
        }
        if memo_key is not None:
            ctx._asset_memo[memo_key] = memo
    if key not in memo:
        if key == "highly_confidential" and ctx.hc_priority is None:
            return None
        fn = _ASSET_FACT_FUNCS.get(key)
        if fn is None:
            return None
        payload = asset.get("payload") or {}
        memo.update(
            fn(
                asset,
                ctx,
                memo["qualified_name"],
                payload,
                payload.get("attributes") or {},
            )
        )
    return memo.get(key)


# How facts about an operation with several source assets combine: it is empty,
# deleted or a system object only when all of them are; Highly Confidential, a
# duplicate or certified when any of them is.
_COMBINED = {
    "deleted": _all_of,
    "empty": _all_of,
    "system_object": _all_of,
    "highly_confidential": _any_of,
    "duplicate": _any_of,
    "certified": _any_of,
}
_ASSET_FACT_FUNCS = {
    "source": _f_source,
    "source_family": _f_source,
    "account": _f_account,
    "age_days": _f_age,
    "deleted": _f_cheap,
    "empty": _f_empty,
    "system_object": _f_cheap,
    "duplicate": _f_cheap,
    "certified": _f_cheap,
    "collection": _f_collection,
    "collection_path": _f_collection,
    "domain": _f_domain,
    "label": _f_label,
    "label_priority": _f_label,
    "highly_confidential": _f_label,
}
_ASSET_FACTS = frozenset(_ASSET_FACT_FUNCS) | {"source_type", "name", "qualified_name"}
_CURATION_FACTS = ("curated", "has_owner", "has_description", "has_term")


class Facts(dict):
    """An operation's facts. Facts of its source asset (and its curation signals) are
    computed when a rule first reads them and memoized per asset; an unknown fact reads
    as None (AC-92.11). Lookups of known facts run at dictionary speed (NFR-10)."""

    __slots__ = ("_asset", "_ctx", "_memo", "_op", "_more")

    def __init__(self, asset=None, ctx=None, op=None, more=None):
        dict.__init__(self)
        self._asset = asset
        self._ctx = ctx
        self._memo = None
        self._op = op
        # Other source assets of the operation (a mirrored database's tables): facts
        # about the whole are combined over all of them.
        self._more = more

    def _asset_memo(self):
        """The asset's memoized facts, created on the first read of one."""

        asset = self._asset
        ctx = self._ctx
        key = asset.get("object_key")
        memo = ctx._asset_memo.get(key) if key is not None else None
        if memo is None:
            payload = asset.get("payload") or {}
            attributes = payload.get("attributes") or {}
            memo = {
                "source_type": str(
                    asset.get("source_type") or payload.get("typeName") or ""
                ),
                "name": str(asset.get("name") or attributes.get("name") or ""),
                "qualified_name": str(
                    asset.get("qualified_name") or attributes.get("qualifiedName") or ""
                ),
            }
            if key is not None:
                ctx._asset_memo[key] = memo
        self._memo = memo
        return memo

    @classmethod
    def of(cls, values: Dict[str, Any]) -> "Facts":
        found = cls()
        found.update(values)
        return found

    def __missing__(self, key):
        value = None
        if key in _CURATION_FACTS and self._op is not None:
            found = self._ctx.curation(self._op) or {}
            for name in _CURATION_FACTS:
                dict.__setitem__(self, name, found.get(name))
            self._op = None
            return dict.__getitem__(self, key)
        memo = self._memo
        if memo is None and self._asset is not None:
            memo = self._asset_memo()
        if (
            key == "highly_confidential"
            and self._ctx is not None
            and self._ctx.hc_priority is None
        ):
            # Without a Highly Confidential label in the tenant it cannot be known.
            dict.__setitem__(self, key, None)
            return None
        if self._more and key in _COMBINED:
            # A mirrored database's tables: combined once per set of sources.
            group = (id(self._more), self._asset.get("object_key"), key)
            cache = self._ctx._combined
            if group not in cache:
                cache[group] = _COMBINED[key](
                    _asset_fact(a, self._ctx, key) for a in [self._asset] + self._more
                )
            value = cache[group]
            dict.__setitem__(self, key, value)
            return value
        if memo is not None:
            if key not in memo:
                fn = _ASSET_FACT_FUNCS.get(key)
                if fn is not None:
                    asset = self._asset
                    payload = asset.get("payload") or {}
                    memo.update(
                        fn(
                            asset,
                            self._ctx,
                            memo["qualified_name"],
                            payload,
                            payload.get("attributes") or {},
                        )
                    )
            value = memo.get(key)
            if key in _CHEAP:
                # Read together by most rules: one lookup each from now on.
                dict.update(self, {k: memo.get(k) for k in _CHEAP if k not in self})
                return value
        dict.__setitem__(self, key, value)
        return value

    def get(self, key, default=None):
        value = self[key]
        return default if value is None else value

    def resolved(self) -> Dict[str, Any]:
        """Every fact, computed (for explanations and tests)."""

        if self._memo is None and self._asset is not None:
            self._asset_memo()
        for name in _CURATION_FACTS + tuple(_ASSET_FACT_FUNCS):
            self[name]
        if self._memo is None:
            for name in _CURATION_FACTS + tuple(_ASSET_FACT_FUNCS):
                if dict.get(self, name) is None:
                    dict.pop(self, name, None)
        return dict(self)


def asset_facts(
    asset: Optional[Dict[str, Any]],
    ctx: FactContext,
    need: Optional[frozenset] = None,
) -> Dict[str, Any]:
    """Facts about a source asset; unreadable facts are None (unknown, never absent)."""

    if asset is None:
        return {}
    return Facts(asset, ctx).resolved()


def _collection_path(planner: Any, collection_id: Optional[str]) -> Optional[str]:
    if not collection_id:
        return None
    cache = getattr(planner, "_policy_paths", None)
    if cache is None:
        by_id = {
            str(o.get("source_id")): o
            for o in (getattr(planner, "by_key", {}) or {}).values()
            if o.get("object_type") == "collection"
        }
        cache = {"_by_id": by_id}
        try:
            planner._policy_paths = cache
        except Exception:  # noqa: BLE001 - a read-only planner just recomputes
            pass
    if collection_id in cache:
        return cache[collection_id]
    by_id = cache["_by_id"]
    names = []
    current, seen = str(collection_id), set()
    while current and current in by_id and current not in seen:
        seen.add(current)
        obj = by_id[current]
        payload = obj.get("payload") or {}
        names.append(str(payload.get("friendlyName") or obj.get("name") or current))
        parent = payload.get("parentCollection") or {}
        current = (
            str(parent.get("referenceName") or "") if isinstance(parent, dict) else ""
        )
    path = "/".join(reversed(names)) if names else str(collection_id)
    cache[collection_id] = path
    return path


_EXISTS_ITEM = frozenset(
    (
        "set_item_description",
        "set_item_label",
        "apply_item_tags",
        "assign_workspace_domain",
    )
)
_EXISTS_CREATE = frozenset(
    ("create_domain", "create_tag", "create_workspace", "create_lakehouse")
)
_DOMAIN_FACTS = frozenset(("domain", "domain_status", "domain_level", "name"))


def op_facts(op: Dict[str, Any], ctx: FactContext) -> Dict[str, Any]:
    """The flat fact row a rule matches for one planned operation. Only the facts the
    policy reads are computed (``ctx.need``); the asset's facts are read lazily."""

    need = ctx.need if ctx.need is not None else frozenset(FACTS)
    kind = op.get("kind")
    asset = ctx.asset_of(op)
    if asset is not None and asset.get("object_type") in (
        "governance_domain",
        "glossary",
        "glossary_term",
        "term",
    ):
        asset = None
    more = None
    keys = op.get("source_keys") or []
    if asset is not None and len(keys) > 1:
        # Operations with the same sources (a mirror, its start, its metadata) share
        # one list, so their combined facts are computed once.
        group = tuple(keys)
        more = ctx._more.get(group)
        if more is None:
            more = ctx._more[group] = [
                a
                for a in (ctx.assets.get(k) or ctx.by_key.get(k) for k in keys[1:])
                if a is not None and a is not asset
            ]
        more = more or None
    kind_type = _TYPES.get(kind) or str(kind or "other")
    facts = Facts(
        asset,
        ctx,
        (
            op
            if ctx.curation is not None and kind_type in ("shortcut", "mirror")
            else None
        ),
        more,
    )
    op_id = op["op_id"]
    rec = op.get("recommendation") or {}
    rec_conf = rec.get("confidence")
    facts["type"] = kind_type
    facts["kind"] = kind
    facts["governance_role"] = (op.get("access_mapping") or {}).get("role")
    facts["fabric_role"] = (op.get("destination") or {}).get("role")
    facts["access_target"] = (
        op.get("destination_label") if op.get("access_mapping") else None
    )
    facts["status"] = op.get("status")
    facts["confidence"] = str(rec_conf).casefold() if rec_conf else None
    facts["recommended"] = bool(
        rec.get("value") is not None and op.get("choice_aspect")
    )
    if "aspect" in need:
        aspect = op.get("choice_aspect")
        if not aspect and op.get("inputs"):
            aspect = next(
                (i.get("aspect") for i in op["inputs"] if not i.get("value")), None
            )
        facts["aspect"] = aspect
    if "disposition" in need:
        facts["disposition"] = op.get("disposition")
    if "exists_in_fabric" in need:
        exists = None
        if kind in ("reuse_domain", "reuse_tag", "reuse_shortcut", "reuse_mirror"):
            exists = True
        elif kind in _EXISTS_ITEM:
            destination = op.get("destination") or {}
            exists = not any(
                isinstance(v, dict) and "op" in v for v in destination.values()
            )
        elif kind in _EXISTS_CREATE:
            exists = any(
                str(c.get("label") or "").startswith("Reuse")
                for c in op.get("choices") or []
            )
        elif kind in ("create_shortcut", "create_mirror"):
            exists = False
        facts["exists_in_fabric"] = exists
    if "fabric_value_empty" in need:
        before = op.get("before")
        empty = None
        if kind == "set_item_description":
            current = (
                (before or {}).get("description")
                if isinstance(before, dict)
                else before
            )
            empty = not str(current or "").strip()
        elif kind == "set_item_label":
            empty = not (
                (before or {}).get("label_id") if isinstance(before, dict) else before
            )
        elif kind == "apply_item_tags":
            empty = not (
                (before or {}).get("tag_ids") if isinstance(before, dict) else before
            )
        facts["fabric_value_empty"] = empty
    if need & _DOMAIN_FACTS and (
        kind in ("create_domain", "reuse_domain")
        or op_id.startswith(("domain", "set_domain"))
    ):
        source = ctx.by_key.get((op.get("source_keys") or [None])[0]) or {}
        payload = source.get("payload") or {}
        facts["domain"] = source.get("name") or op.get("destination_label")
        facts["domain_status"] = payload.get("status")
        facts["name"] = source.get("name") or op.get("destination_label")
        facts["domain_level"] = op.get("source_level") or op.get("level")
    group = op.get("destination_group")
    if group:
        if "group_size" in need:
            facts["group_size"] = ctx._groups.get(group)
        if "domain" in need:
            rec_dest = ctx.destinations.get(group) or {}
            if rec_dest.get("domain") and not facts.get("domain"):
                facts["domain"] = rec_dest["domain"]
    if "on_mirror" in need:
        facts["on_mirror"] = op_id.startswith(
            ("mirror_description|", "mirror_label|", "mirror_tags|")
        )
    if "creates_workspace" in need:
        facts["creates_workspace"] = kind == "create_workspace"
    if "guided_steps" in need:
        facts["guided_steps"] = op.get("status") == "guided" or any(
            not c.get("done") for c in op.get("checklist") or []
        )
    if "connection_found" in need:
        facts["connection_found"] = _connection_found(op, facts, ctx, kind_type)
    return facts


def _connection_found(op, facts, ctx, kind_type) -> Optional[bool]:
    """Whether a Fabric connection serves the operation: its own (decided) connection,
    or one whose endpoint names its account; None when connections are not read."""

    if kind_type not in ("shortcut", "mirror"):
        return None
    for item in op.get("inputs") or []:
        if item.get("aspect") == "connection":
            if item.get("value") not in (None, ""):
                return True
            break
    else:
        return None
    finder = getattr(ctx, "connection_for", None)
    if finder is None:
        return None
    return finder(op, facts) is not None


# ---------------------------------------------------------------------------------------
# Actions
# ---------------------------------------------------------------------------------------
def _base(op: Dict[str, Any]) -> str:
    return op.get("base_op") or op["op_id"]


def _derived_recommendation(op: Dict[str, Any]) -> Optional[Tuple[str, Any, str]]:
    """``(aspect, value, confidence)`` the built-in recommender gives the op's open
    choice, or None."""

    aspect = op.get("choice_aspect")
    rec = op.get("recommendation") or {}
    if aspect and rec.get("value") is not None:
        return aspect, rec["value"], str(rec.get("confidence") or "low").casefold()
    if aspect == "reuse":
        existing = [
            c
            for c in op.get("choices") or []
            if c.get("value") != "defer"
            and str(c.get("label") or "").startswith("Reuse")
        ]
        if len(existing) == 1:
            # Exactly one Fabric item has this name: reusing it is the clear answer.
            return "reuse", existing[0]["value"], "high"
    return None


def _fill(pattern: str, facts: Dict[str, Any]) -> Optional[str]:
    from sempy_labs.migration._purview_to_fabric._template import slug

    missing = []

    def sub(match):
        value = facts.get(match.group(1))
        if value in (None, ""):
            missing.append(match.group(1))
            return ""
        return str(value) if match.group(1) not in ("source_family",) else slug(value)

    text = _PLACEHOLDER.sub(sub, str(pattern))
    return None if missing else text.strip()


def decisions_of(
    rule: Dict[str, Any],
    row: Dict[str, Any],
    facts: Dict[str, Any],
    ctx: FactContext,
) -> Tuple[List[Tuple[str, str, Any]], Optional[str]]:
    """``([(subject, aspect, value)], why-not)`` a rule records for one row."""

    then = rule["then_eff"]
    out: List[Tuple[str, str, Any]] = []
    kind = row.get("_row")
    if kind == "concept":
        if rule["outcome"] in ("defer", "hide"):
            review = then.get("review") or {}
            out.append(
                (
                    row["subject"],
                    "defer",
                    {
                        "status": "deferred",
                        "reason": _review_reason(rule, review),
                        "until": review.get("until"),
                        "by_policy": rule["id"],
                        "hidden": rule["outcome"] == "hide",
                    },
                )
            )
        return out, None
    if kind == "destination":
        if then.get("accept") == "recommendation":
            rec = ctx.destinations.get(row["gid"]) or {}
            if rec.get("value") is None:
                return [], "no recommendation"
            out.append((row["subject"], "destination_map", rec["value"]))
        dest = then.get("destination")
        if dest:
            value = _destination_value(
                dest,
                facts,
                ctx,
                (ctx.destinations.get(row["gid"]) or {}).get("domain_ref"),
            )
            if value is None:
                return [], "the destination pattern has no value for this group"
            out.append((row["subject"], "destination_map", value))
        return out, None
    op = row["op"]
    base = _base(op)
    if rule["outcome"] in ("defer", "hide"):
        review = then.get("review") or {}
        status = review.get("status") or (
            "excluded" if rule["outcome"] == "hide" else "deferred"
        )
        out.append(
            (
                base,
                "review",
                {
                    "status": status,
                    "reason": _review_reason(rule, review),
                    "until": review.get("until"),
                    "source_hashes": list(op.get("source_hashes") or []),
                    "by_policy": rule["id"],
                },
            )
        )
        return out, None
    why = None
    if then.get("accept") == "recommendation":
        found = _derived_recommendation(op)
        if found is None:
            why = "no recommendation"
        else:
            out.append((op["op_id"], found[0], found[1]))
    elif then.get("accept") == "connection":
        asks = any(i.get("aspect") == "connection" for i in op.get("inputs") or [])
        found = (
            ctx.connection_for(op, facts)
            if asks and hasattr(ctx, "connection_for")
            else None
        )
        if not asks:
            # A mirror's start or a reuse reads its connection from elsewhere.
            why = "it takes no connection"
        elif found is None:
            why = "no matching connection"
        else:
            out.append((op["op_id"], "connection", found))
    choice = then.get("choice")
    if isinstance(choice, dict) and "value" in choice:
        aspect = choice.get("aspect") or op.get("choice_aspect")
        allowed = [c.get("value") for c in op.get("choices") or []]
        if not aspect:
            why = "nothing to choose"
        elif (
            allowed
            and aspect == op.get("choice_aspect")
            and choice["value"] not in allowed
        ):
            why = f"'{choice['value']}' is not one of its choices"
        else:
            out.append((op["op_id"], aspect, choice["value"]))
    value = then.get("value")
    if isinstance(value, dict) and value.get("transform"):
        from sempy_labs.migration._purview_to_fabric import _mappings

        cleaned = _mappings.transform_value(op, value)
        if cleaned is not None:
            out.append((op["op_id"], "value", cleaned))
    for aspect in ("assign", "wave", "priority"):
        if then.get(aspect) is not None:
            val = then[aspect]
            if aspect == "wave":
                val = _wave(val, facts, ctx)
                if val is None:
                    continue
            if aspect == "assign":
                val = _fill(str(val), facts)
                if not val:
                    continue
            out.append((base, aspect, val))
    return out, (why if not out else None)


def _review_reason(rule: Dict[str, Any], review: Dict[str, Any]) -> str:
    cached = rule.get("_review_reason")
    if cached is not None:
        return cached
    rule["_review_reason"] = _reason_text(rule, review)
    return rule["_review_reason"]


def _reason_text(rule: Dict[str, Any], review: Dict[str, Any]) -> str:
    text = review.get("reason") or rule["title"]
    until = review.get("until")
    if until and str(until).startswith("capability:"):
        text += (
            f" (until Fabric supports {str(until).split(':', 1)[1].replace('_', ' ')})"
        )
    return f"Policy: {text}"


def _wave(value: Any, facts: Dict[str, Any], ctx: FactContext) -> Optional[str]:
    if value == "by_label":
        if facts.get("highly_confidential"):
            return "3"
        if facts.get("label"):
            return "2"
        return "1"
    if value == "pilot":
        pilot = getattr(ctx, "pilot_domain", None)
        if not pilot or not facts.get("domain"):
            return None
        return "1" if str(facts["domain"]).casefold() == pilot.casefold() else "2"
    return str(value) if value not in (None, "") else None


def _destination_value(
    dest: Dict[str, Any],
    facts: Dict[str, Any],
    ctx: FactContext,
    domain: Optional[Dict[str, Any]] = None,
):
    ws_name = _fill(dest["workspace"], facts)
    if not ws_name:
        return None
    directory = getattr(ctx, "directory", None) or {}
    existing = next(
        (
            w
            for w in directory.get("workspaces") or []
            if str(w.get("name") or w.get("displayName") or "").casefold()
            == ws_name.casefold()
        ),
        None,
    )
    if existing is not None:
        workspace = {
            "id": existing.get("id"),
            "name": existing.get("name") or existing.get("displayName"),
        }
    else:
        capacity = next(
            (c for c in directory.get("capacities") or [] if c.get("id")), None
        )
        if capacity is None:
            return None
        workspace = {
            "id": None,
            "name": ws_name,
            "new": {
                "name": ws_name,
                "capacity_id": capacity["id"],
                "capacity_name": capacity.get("displayName") or "",
            },
        }
        if domain:
            # A planned workspace joins the domain it is named for.
            workspace["new"]["domain_id"] = domain["id"]
            workspace["new"]["domain_name"] = domain.get("name")
    value: Dict[str, Any] = {
        "workspace": workspace,
        "domain": domain,
        "lakehouse": None,
    }
    if dest.get("lakehouse"):
        lh_name = _fill(dest["lakehouse"], facts)
        if lh_name:
            found = None
            if workspace.get("id") and callable(getattr(ctx, "lakehouses", None)):
                found = next(
                    (
                        lh
                        for lh in ctx.lakehouses(workspace["id"])
                        if str(lh.get("name") or "").casefold() == lh_name.casefold()
                    ),
                    None,
                )
            value["lakehouse"] = (
                {"id": found["id"], "name": found["name"]}
                if found
                else {"id": None, "name": lh_name, "new": {"name": lh_name}}
            )
    return value


# ---------------------------------------------------------------------------------------
# Evaluation
# ---------------------------------------------------------------------------------------
def virtual_record(
    subject: str, aspect: str, value: Any, rule: Dict[str, Any], policy: Policy
) -> Dict[str, Any]:
    """A derived decision: what Decisions reads under the person's own records. Its
    provenance (the rule, the profile and its version) is shared by the rule's records.
    """

    # The value's canonical JSON, not its repr: equal values always get the same ID
    # (repr depends on the order of a dict's keys), also after a JSON round trip.
    digest = hashlib.blake2b(
        f"{subject}\x1f{aspect}\x1f{rule['id']}\x1f{policy.ref}\x1f"
        f"{contract.canonical_json(value)}".encode("utf-8", "surrogatepass"),
        digest_size=12,
    ).hexdigest()
    provenance = rule.get("_provenance")
    if provenance is None or provenance["policy"]["profile"] != policy.ref:
        provenance = rule["_provenance"] = {
            "actor": f"Policy: {policy.label}",
            "decided_at": "",
            "reason": rule["title"],
            "policy": {
                "rule": rule["id"],
                "title": rule["title"],
                "layer": rule["layer"],
                "profile": policy.ref,
                "outcome": rule["outcome"],
            },
        }
    return {
        "decision_id": f"policy:{digest}",
        "record_id": f"policy:{digest}",
        "source_key": subject,
        "choice": aspect,
        "destination": {"value": value},
        "virtual": True,
        "provenance": provenance,
    }


class Evaluation:
    """What a policy decides on one plan: the derived decisions, each row's outcome,
    per-rule reach, conflicts and checks."""

    def __init__(self, policy: Policy):
        self.policy = policy
        self.overlay: Dict[Tuple[str, str], Dict[str, Any]] = {}
        self.outcomes: Dict[str, Dict[str, Any]] = {}
        self.concepts: Dict[str, Dict[str, Any]] = {}
        self.destinations: Dict[str, Dict[str, Any]] = {}
        self.stats: Dict[str, Dict[str, int]] = {
            r["id"]: {
                "matches": 0,
                "applies": 0,
                "wins": 0,
                "groups": 0,
                "also": 0,
                "exceptions": 0,
                "conflicts": 0,
            }
            for r in policy.rules
        }
        self.conflicts: List[Dict[str, Any]] = []
        # What a person's own decision (an exception) takes from a rule: AC-92.9.
        self.exceptions: Dict[Tuple[str, str], Dict[str, Any]] = {}
        self.checks: List[Dict[str, str]] = []
        self.seconds = 0.0

    def overlay_digest(self) -> str:
        return contract.payload_hash(
            sorted(r["decision_id"] for r in self.overlay.values())
        )


def _extra_rows(concepts, destinations):
    """Rows besides operations: governance concepts and source groups."""

    for kind, info in concepts.items():
        facts = Facts.of(
            {"type": "concept", "concept": kind, "item_count": info.get("count")}
        )
        yield {
            "_row": "concept",
            "subject": f"concept|{CONCEPTS[kind]}",
            "id": f"concept|{kind}",
        }, facts
    for gid, rec in destinations.items():
        facts = Facts.of(
            {
                "type": "destination",
                "kind": "destination",
                "recommended": rec.get("value") is not None,
                "confidence": rec.get("confidence"),
                "collection": rec.get("collection"),
                "source": rec.get("source"),
                "source_family": slug_key(rec.get("source")),
                "account": rec.get("account"),
                "domain": rec.get("domain"),
                "group_size": rec.get("items"),
                "creates_workspace": bool(
                    ((rec.get("value") or {}).get("workspace") or {}).get("new")
                ),
            }
        )
        yield {
            "_row": "destination",
            "gid": gid,
            "subject": f"destmap:{gid}",
            "id": f"destmap:{gid}",
        }, facts


def evaluate(
    policy: Policy,
    ops: List[Dict[str, Any]],
    ctx: FactContext,
    person: Any,
    concepts: Optional[Dict[str, Dict[str, Any]]] = None,
) -> Evaluation:
    """Evaluate ``policy`` over the plan's operations, governance concepts and source
    groups. ``person`` is the person's own decisions (no policy layer): a recorded
    decision on an aspect is an exception the rule leaves alone."""

    started = time.perf_counter()
    result = Evaluation(policy)
    groups: Dict[str, int] = {}
    for op in ops:
        group = op.get("destination_group")
        if group:
            groups[group] = groups.get(group, 0) + 1
    ctx._groups = groups
    ctx.need = policy.needed
    ctx._asset_memo = {}
    ctx._combined = {}
    ctx._more = {}
    # Per type: (rule, tests, passive, stats) in rank order.
    compiled: Dict[str, List[Tuple[Dict[str, Any], tuple, bool, Dict[str, int]]]] = {}
    ranks: Dict[Tuple[str, str], Tuple] = {}
    overlay = result.overlay

    def run(row: Dict[str, Any], facts: Facts, row_kind: str, row_id: str) -> None:
        kind = facts["type"] or "*"
        candidates = compiled.get(kind)
        if candidates is None:
            candidates = compiled[kind] = [
                (
                    r,
                    tuple(r["tests"]),
                    r["outcome"] in ("settle", "decide", "ask") and not r["then_eff"],
                    result.stats[r["id"]],
                )
                for r in policy.candidates(kind)
            ]
        applied: List[Dict[str, Any]] = []
        decided: Optional[Dict[str, str]] = None
        for rule, tests, passive, stats in candidates:
            for fact, test in tests:
                if not test(facts[fact]):
                    break
            else:
                stats["matches"] += 1
                if passive:
                    applied.append(rule)
                    stats["applies"] += 1
                    continue
                found, why = decisions_of(rule, row, facts, ctx)
                if not found and why and rule["outcome"] in ("settle", "decide"):
                    continue
                took = False
                for subject, aspect, value in found:
                    key = (subject, aspect)
                    record = (
                        person.record(subject, aspect) if person is not None else None
                    )
                    if record is not None and not is_reset(record):
                        stats["exceptions"] += 1
                        if key not in result.exceptions:
                            personal_value = (record.get("destination") or {}).get(
                                "value"
                            )
                            rule_value = value
                            if aspect == "review":
                                personal_value = (personal_value or {}).get("status")
                                rule_value = (rule_value or {}).get("status")
                            result.exceptions[key] = {
                                "subject": subject,
                                "aspect": aspect,
                                "rule": rule["id"],
                                "title": rule["title"],
                                "layer": rule["layer"],
                                "value": _shown(rule_value),
                                "outcome": rule["outcome"],
                                "different": contract.canonical_json(personal_value)
                                != contract.canonical_json(rule_value),
                                "op_id": (
                                    row["op"]["op_id"] if row_kind == "op" else None
                                ),
                            }
                        continue
                    if key in overlay:
                        if ranks[key] == rule["rank"] and contract.canonical_json(
                            overlay[key]["destination"]["value"]
                        ) != contract.canonical_json(value):
                            stats["conflicts"] += 1
                            result.conflicts.append(
                                {
                                    "subject": subject,
                                    "aspect": aspect,
                                    "kept": overlay[key]["provenance"]["policy"][
                                        "rule"
                                    ],
                                    "rule": rule["id"],
                                }
                            )
                        continue
                    overlay[key] = virtual_record(subject, aspect, value, rule, policy)
                    ranks[key] = rule["rank"]
                    if decided is None:
                        decided = {}
                    decided[aspect] = rule["id"]
                    took = True
                if took or not found:
                    applied.append(rule)
                    stats["applies"] += 1
        if not applied:
            return
        strongest = applied[0] if len(applied) == 1 else _strongest(applied)
        # What it decided: operations (By rule lists them), or source groups and
        # concepts (Where it goes and What's left show them).
        result.stats[strongest["id"]]["wins" if row_kind == "op" else "groups"] += 1
        if row_kind == "op" and len(applied) > 1:
            for other in applied:
                if other is not strongest:
                    result.stats[other["id"]]["also"] += 1
        entry = {
            "outcome": strongest["outcome"],
            "rule": strongest["id"],
            "title": strongest["title"],
            "layer": strongest["layer"],
            "confidence": strongest["confidence"],
            "safety": strongest["safety"],
            "rec_confidence": facts["confidence"],
            "decided": decided or {},
            "rules": [r["id"] for r in applied],
        }
        notes = [r["then_eff"]["note"] for r in applied if r["then_eff"].get("note")]
        if notes:
            entry["notes"] = notes
        tasks = sorted(
            {
                TASK_KINDS[r["then_eff"]["task"]]
                for r in applied
                if r["then_eff"].get("task") in TASK_KINDS
                and r["outcome"] in ("settle", "decide")
            }
        )
        if tasks:
            # What is done by hand instead of decided: guided steps, or creating the
            # connection the landing needs (the tool creates one only when a person asks).
            entry["task"] = tasks
        # AC-92.9: the facts that made the deciding rule match, for "why".
        entry["matched"] = [
            [f, _shown(facts[f])] for f in strongest["when"] if f != "type"
        ][:6]
        if row_kind == "op":
            result.outcomes[row_id] = entry
        elif row_kind == "concept":
            result.concepts[row_id] = entry
        else:
            result.destinations[row_id] = entry

    # Evaluation allocates many short-lived rows and no reference cycles: the cyclic
    # garbage collector is paused meanwhile (NFR-10).
    collecting = gc.isenabled()
    gc.disable()
    try:
        for op in ops:
            if op.get("status") in _DONE:
                continue
            run({"_row": "op", "op": op}, op_facts(op, ctx), "op", op["op_id"])
        for row, facts in _extra_rows(concepts or {}, ctx.destinations):
            run(row, facts, row["_row"], row["id"])
    finally:
        if collecting:
            gc.enable()
    result.seconds = time.perf_counter() - started
    return result


def _shown(value: Any) -> Any:
    """A fact value as shown in "why" (bounded, JSON-safe)."""

    if value is None or isinstance(value, (bool, int, float)):
        return value
    return str(value)[:80]


def _strongest(applied: List[Dict[str, Any]]) -> Dict[str, Any]:
    """The outcome that holds (AC-92.4): a safety ask, defer or hide beats everything;
    a recorded review (defer or hide) decides visibility; otherwise the highest-ranked
    rule (layer, priority, specificity), the more restrictive on a tie."""

    def best(rules):
        return max(
            rules, key=lambda r: (r["rank"], STRENGTH[r["outcome"]], -r["order"])
        )

    safety = [
        r
        for r in applied
        if r.get("safety") and r["outcome"] in ("ask", "defer", "hide")
    ]
    if safety:
        return max(
            safety, key=lambda r: (STRENGTH[r["outcome"]], r["rank"], -r["order"])
        )
    reviews = [r for r in applied if r["outcome"] in ("defer", "hide")]
    return best(reviews or applied)


def is_reset(record: Optional[Dict[str, Any]]) -> bool:
    if not record or record.get("virtual"):
        return False
    return (record.get("destination") or {}).get("value") == POLICY_RESET


# ---------------------------------------------------------------------------------------
# Annotation, partition, digest
# ---------------------------------------------------------------------------------------
_DONE = ("applied", "noop")


def annotate(
    ops: List[Dict[str, Any]],
    evaluation: Optional[Evaluation],
    person: Any,
    effective: Any = None,
) -> None:
    """Set ``op["policy"]`` on every operation the policy touched: its outcome, the rule
    and profile, and whether it is *settled*: ready, included, not hidden, and each
    dependency done, settled, or ready and addable (not hidden, not an ask), in which
    case it is added to the policy approve and counted (AC-92.6, AC-46.7). Removes
    stale annotations. ``effective`` reads review statuses (the person's or a rule's).
    """

    by_id = {op["op_id"]: op for op in ops}
    for op in ops:
        op.pop("policy", None)
        op.pop("review_hidden", None)
    if evaluation is None:
        return
    policy = evaluation.policy
    effective = effective if effective is not None else person
    for op in ops:
        review = effective.get(_base(op), "review") if effective is not None else None
        if isinstance(review, dict) and review.get("status") in (
            "deferred",
            "excluded",
        ):
            # Hidden work is counted as intentionally excluded in the closeout (AC-92.10).
            op["review_hidden"] = {
                "status": review["status"],
                "reason": review.get("reason"),
                "rule": review.get("by_policy"),
            }
    for op_id, entry in evaluation.outcomes.items():
        op = by_id.get(op_id)
        if op is None:
            continue
        note = dict(entry, profile=policy.ref, profile_label=policy.label)
        if (
            op.get("kind") in ("assign_domain_role", "assign_workspace_role")
            and note.get("outcome") == "settle"
        ):
            # Access grants can be suggested, never put in the Automatic bucket,
            # including rules imported from an older or edited profile (FR-88).
            note["outcome"] = "decide"
        review = person.get(_base(op), "review") if person is not None else None
        if (
            isinstance(review, dict)
            and review.get("status")
            and not review.get("by_policy")
        ):
            note["exception"] = "review"
        elif person is not None and person.get(_base(op), EXCEPTION):
            # "Make exception" on an ask or settle: the person handles it (AC-92.9).
            note["exception"] = "mine"
        op["policy"] = note

    def hidden(op) -> bool:
        review = effective.get(_base(op), "review") if effective is not None else None
        return isinstance(review, dict) and review.get("status") in (
            "deferred",
            "excluded",
        )

    memo: Dict[str, str] = {}

    def verdict(op_id: str, trail: Tuple[str, ...] = ()) -> str:
        """'done', 'settled', 'addable' (ready, joins the approve) or 'no'."""

        if op_id in memo:
            return memo[op_id]
        op = by_id.get(op_id)
        if op is None or op_id in trail:
            return "no"
        if op.get("status") in _DONE:
            memo[op_id] = "done"
            return "done"
        note = op.get("policy") or {}
        ready = (
            op.get("status") == "ready"
            and op.get("included", True)
            and not hidden(op)
            and not note.get("exception")
            and all(
                verdict(d, trail + (op_id,)) != "no" for d in op.get("depends_on") or []
            )
        )
        if not ready:
            result = "no"
        elif note.get("outcome") == "settle":
            result = "settled"
        elif note.get("outcome") in (None, "decide"):
            result = "addable"
        else:
            result = "no"
        memo[op_id] = result
        return result

    for op in ops:
        note = op.get("policy")
        if note is None:
            continue
        note["settled"] = (
            note.get("outcome") == "settle" and verdict(op["op_id"]) == "settled"
        )
        if note.get("outcome") == "settle" and not note["settled"]:
            note["waiting"] = _waiting(op, by_id, memo, hidden)


def _waiting(op, by_id, memo, hidden) -> str:
    if op.get("status") != "ready":
        return f"it is {str(op.get('status') or '').replace('_', ' ')}"
    if not op.get("included", True):
        return "it is excluded"
    if hidden(op):
        return "it is hidden"
    if (op.get("policy") or {}).get("exception"):
        return "it has your own decision"
    for dep in op.get("depends_on") or []:
        if memo.get(dep) == "no":
            other = by_id.get(dep) or {}
            return f"it waits for '{other.get('title') or dep}'"
    return "it is not ready"


# ``then: {task: ...}``: what an operation's open question becomes instead (a task).
TASK_KINDS = {True: "guided", "guided": "guided", "connection": "connection"}
# Where each operation stands for the policy strip. ``left`` operations are counted as
# decisions (the Worklist cards they share), ``review`` are ready operations a rule asks
# you to look at before approving, ``guided`` are tasks done by hand (Run > Guided
# work), ``waiting`` wait for other work, ``write`` needs a workspace writer, and
# ``blocked`` has another blocker.
BUCKETS = (
    "settled",
    "approve",
    "review",
    "deferred",
    "hidden",
    "guided",
    "waiting",
    "blocked",
    "write",
    "left",
    "done",
)
_REASON_TEXT = {
    "destination": "no destination chosen for its source group",
    "connection": "no connection matched by endpoint",
    "guided": "guided steps to do by hand",
    "choice:grant": "domain roles to approve",
    "choice:reuse": "reuse an existing item or create one",
    "choice:scope": "what to mirror",
    "choice:representation": "files or tables",
    "other": "no rule covers it",
}
_PREREQUISITE = "Waiting for its prerequisite"


def _left_reason(code: str, title: Optional[str] = None) -> str:
    if code.startswith("ask:"):
        return f"asked by the rule \u201c{title or code[4:]}\u201d"
    if code in _REASON_TEXT:
        return _REASON_TEXT[code]
    aspect = code.split(":", 1)[-1].replace("_", " ")
    return f"{aspect} to choose"


def open_after_tasks(asked: List[str], note: Dict[str, Any]) -> List[str]:
    """The questions still to decide once the guided tasks a rule made are taken out.
    When creating the Fabric connection is a task, the operation's own other questions
    (a backing storage path) are asked once the connection exists, since nothing lands
    without it; where its source group lands stays a decision."""

    tasks = set(note.get("task") or ())
    if not tasks:
        return list(asked)
    rest = [q for q in asked if q not in tasks]
    if "connection" in tasks and "connection" in asked:
        rest = [q for q in rest if q == "destination"]
    return rest


def task_covers(asked: List[str], note: Dict[str, Any]) -> bool:
    """Whether every open question of an operation is a guided task (Run > Guided
    work), so it is not a decision."""

    return bool(asked) and bool(note.get("task")) and not open_after_tasks(asked, note)


def _bucket(
    op: Dict[str, Any],
    review: Optional[str],
    note: Dict[str, Any],
    settled: bool,
    asked: List[str],
    resolved: bool,
) -> str:
    """The bucket of one operation. ``asked`` is its open questions (see
    :func:`_queues.questions`) without what a rule answers; ``resolved`` is whether it
    is (or, simulated, would be) ready."""

    status = op.get("status")
    if status in _DONE:
        return "done"
    if review == "excluded" or not op.get("included", True):
        return "hidden"
    if review == "deferred" or status == "deferred":
        return "deferred"
    if (
        not resolved
        and not asked
        and (op.get("run_blocked") or {}).get("need") == "run"
    ):
        return "write"
    if settled:
        return "settled"
    if note.get("outcome") == "ask" and not note.get("exception"):
        if asked:
            return "left"
        if resolved:
            return "review"
    elif resolved:
        return "approve"
    if task_covers(asked, note):
        return "guided"
    if asked:
        return "left"
    blockers = [str(b) for b in op.get("blockers") or []]
    if not blockers or any(b.startswith(_PREREQUISITE) for b in blockers):
        return "waiting"
    return "blocked"


OWN_DECISION_TEXT = "Deferred or excluded by your own decision"


def out_bucket(op: Dict[str, Any], review: Optional[str]) -> Optional[str]:
    """``hidden`` or ``deferred`` when an open operation is out of the plan (as the
    strip counts it), else None. ``review`` is its review status, if any."""

    if op.get("status") in _DONE:
        return None
    if review == "excluded" or not op.get("included", True):
        return "hidden"
    if review == "deferred" or op.get("status") == "deferred":
        return "deferred"
    return None


def out_key(op: Dict[str, Any], note: Dict[str, Any]) -> Tuple[str, str]:
    """``(rule, text)`` a deferred or hidden operation is listed under: the rule that
    deferred or hid it, else the plan's own reason (or the person's decision)."""

    if note.get("outcome") in ("defer", "hide") and note.get("rule"):
        return note["rule"], str(note.get("title") or note["rule"])
    text = next(
        (str(b) for b in op.get("blockers") or [] if str(b).strip()),
        OWN_DECISION_TEXT,
    )
    return "", text.split(":")[0].strip()[:120]


class _Tally:
    """Counts per bucket, the decisions left (distinct questions) and why they are
    left, and the guided tasks by source account."""

    def __init__(self, asset_of: Optional[Callable[[Dict[str, Any]], Any]] = None):
        from sempy_labs.migration._purview_to_fabric import _queues as queues

        self.queues = queues
        self.asset_of = asset_of
        self.counts = {b: 0 for b in BUCKETS}
        self.hidden_by_policy = 0
        self.units: set = set()
        self.reasons: Dict[str, Dict[str, Any]] = {}
        self.guided: Dict[Tuple[str, str], int] = {}
        # Why work is deferred or hidden: by the rule, else by the plan's own reason.
        self.out: Dict[str, Dict[Tuple[str, str], int]] = {"deferred": {}, "hidden": {}}

    def add(
        self,
        op: Dict[str, Any],
        review: Optional[str],
        note: Dict[str, Any],
        settled: bool,
        asked: List[str],
        resolved: bool,
    ) -> None:
        bucket = _bucket(op, review, note, settled, asked, resolved)
        self.counts[bucket] += 1
        if bucket in self.out:
            key = out_key(op, note)
            found = self.out[bucket]
            found[key] = found.get(key, 0) + 1
        if bucket == "hidden":
            self.hidden_by_policy += bool(note.get("outcome") == "hide")
            return
        if bucket == "guided":
            key = self._where(op) + (
                "connection" if "connection" in asked else "guided",
            )
            self.guided[key] = self.guided.get(key, 0) + 1
            return
        if bucket != "left":
            return
        asks = note.get("outcome") == "ask" and not note.get("exception")
        if note.get("task") and not asks:
            asked = open_after_tasks(asked, note)
        where = self._where(op)
        dest = (
            self.queues.question_unit(op, "destination", where)
            if "destination" in asked
            else None
        )
        own = [q for q in asked if q != "destination"]
        # The Worklist card the operation is on: the same keys the Worklist groups by.
        card = (
            self.queues.card_key(
                self.queues.card_row(op, self._asset(op)), grouped=True
            )
            if own or asks
            else None
        )
        units = [u for u in (dest, card) if u is not None]
        self.units.update(units)
        codes = [f"ask:{note.get('rule')}"] if asks else asked
        for code in codes:
            entry = self.reasons.get(code)
            if entry is None:
                entry = self.reasons[code] = {
                    "code": code,
                    "title": note.get("title") if code.startswith("ask:") else None,
                    "units": set(),
                    "ops": 0,
                    "kinds": {},
                }
            if asks:
                entry["units"].update(units)
            elif code == "destination":
                entry["units"].add(dest)
            elif card is not None:
                entry["units"].add(card)
            entry["ops"] += 1
            kind = type_of(op.get("kind"))
            entry["kinds"][kind] = entry["kinds"].get(kind, 0) + 1

    def _asset(self, op):
        return self.asset_of(op) if self.asset_of is not None else None

    def _where(self, op) -> Tuple[str, str]:
        """``(source, account)`` of an operation (memoized per source group)."""

        parts = str(op.get("destination_account") or "").split("|")
        if len(parts) >= 3:
            return parts[1], parts[2]
        asset = self.asset_of(op) if self.asset_of is not None else None
        if asset is None:
            return ("", "")
        payload = asset.get("payload") or {}
        attributes = payload.get("attributes") or {}
        qn = str(asset.get("qualified_name") or attributes.get("qualifiedName") or "")
        source = _f_source(asset, None, qn, payload, attributes)["source"]
        return str(source or ""), str(_host(qn) or "")

    def result(self) -> Dict[str, Any]:
        counts = dict(self.counts)
        counts["hidden_by_policy"] = self.hidden_by_policy
        counts["decisions"] = len(self.units)
        counts["destination_units"] = sum(
            1 for u in self.units if u[0] == "destination"
        )
        reasons = [
            {
                "code": e["code"],
                "text": _left_reason(e["code"], e["title"]),
                "rule": e["code"][4:] if e["code"].startswith("ask:") else None,
                "decisions": len(e["units"]) or 1,
                "ops": e["ops"],
                "kinds": e["kinds"],
            }
            for e in self.reasons.values()
        ]
        reasons.sort(key=lambda r: (-r["decisions"], -r["ops"], r["code"]))
        counts["reasons"] = reasons[:12]
        counts["guided_groups"] = [
            {"source": s, "account": a, "task": k, "count": n}
            for (s, a, k), n in sorted(self.guided.items(), key=lambda kv: -kv[1])[:20]
        ]
        for bucket, found in self.out.items():
            counts[f"{bucket}_reasons"] = [
                {"rule": rule or None, "text": text, "ops": n}
                for (rule, text), n in sorted(found.items(), key=lambda kv: -kv[1])[:12]
            ]
        counts["guided_sources"] = len(self.guided)
        counts["connection_tasks"] = sum(
            1 for (_, _, k) in self.guided if k == "connection"
        )
        return counts


def partition(
    ops: Iterable[Dict[str, Any]],
    hidden: Callable[[Dict[str, Any]], Optional[str]],
    asset_of: Optional[Callable[[Dict[str, Any]], Any]] = None,
) -> Dict[str, Any]:
    """Counts for the simulation strip (see :data:`BUCKETS`), the number of decisions
    left (distinct questions, not operations), why they are left and the guided tasks.
    ``hidden(op)`` gives the review status hiding it (or None)."""

    from sempy_labs.migration._purview_to_fabric import _queues as queues

    tally = _Tally(asset_of)
    for op in ops:
        tally.add(op, hidden(op), *_bucket_facts(op, queues))
    return tally.result()


def _bucket_facts(
    op: Dict[str, Any], queues: Any
) -> Tuple[Dict[str, Any], bool, List[str], bool]:
    """``(note, settled, asked, resolved)`` of one operation, as :func:`_bucket` takes them."""

    note = op.get("policy") or {}
    status = op.get("status")
    asked = (
        queues.questions(op)
        if status not in _DONE and status not in ("ready", "deferred")
        else []
    )
    return note, bool(note.get("settled")), asked, status == "ready"


def op_bucket(op: Dict[str, Any], review: Optional[str]) -> str:
    """The bucket (see :data:`BUCKETS`) one operation is counted in by :func:`partition`."""

    from sempy_labs.migration._purview_to_fabric import _queues as queues

    return _bucket(op, review, *_bucket_facts(op, queues))


def settled_digest(ops: List[Dict[str, Any]]) -> Dict[str, Any]:
    """What "Approve settled by policy" approves (AC-92.6): the settled operations and
    the ready operations they depend on (added and counted), grouped by rule with their
    kinds and destinations, how many the recommender alone would rate Low, and a hash
    of the exact set."""

    by_id = {op["op_id"]: op for op in ops}
    settled = [
        op
        for op in ops
        if (op.get("policy") or {}).get("settled") and op.get("status") == "ready"
    ]
    added: Dict[str, Dict[str, Any]] = {}

    def add_deps(op):
        for dep in op.get("depends_on") or []:
            other = by_id.get(dep)
            if (
                other is None
                or dep in added
                or other.get("status") != "ready"
                or (other.get("policy") or {}).get("settled")
            ):
                continue
            added[dep] = other
            add_deps(other)

    for op in settled:
        add_deps(op)
    by_rule: Dict[str, Dict[str, Any]] = {}
    low = 0
    for op in settled:
        note = op["policy"]
        entry = by_rule.setdefault(
            note["rule"],
            {
                "rule": note["rule"],
                "title": note.get("title"),
                "count": 0,
                "kinds": {},
                "destinations": {},
            },
        )
        entry["count"] += 1
        kind = type_of(op.get("kind"))
        entry["kinds"][kind] = entry["kinds"].get(kind, 0) + 1
        where = str(op.get("destination_label") or "")[:80]
        if where and (where in entry["destinations"] or len(entry["destinations"]) < 5):
            entry["destinations"][where] = entry["destinations"].get(where, 0) + 1
        if str(note.get("rec_confidence") or "") == "low":
            low += 1
    chosen = settled + list(added.values())
    ids = sorted(op["op_id"] for op in chosen)
    return {
        "count": len(chosen),
        "settled": len(settled),
        "dependencies": len(added),
        "op_ids": ids,
        "digest": contract.payload_hash(ids),
        "fingerprints": {op["op_id"]: op.get("fingerprint") for op in chosen},
        "by_rule": sorted(by_rule.values(), key=lambda e: -e["count"]),
        "low_on_own": low,
        "confirm": len(chosen) > CONFIRM_OVER,
    }


def suggestions(reason: Dict[str, Any], policy: Optional["Policy"]) -> List[Dict]:
    """Every "Make a rule from this" for one reason work is left (see :func:`suggest`);
    for missing connections also guided tasks to create them."""

    found = [s for s in [suggest(reason, policy)] if s is not None]
    if reason["code"] == "connection":
        found.append(
            {
                "label": "Draft a rule: manual tasks to create them",
                "rule": {
                    "id": "my-connection-tasks",
                    "title": "Ask someone to create the missing connections (a guided "
                    "task per storage account)",
                    "outcome": "settle",
                    "stage": "landing",
                    "when": {"type": ["shortcut", "mirror"], "connection_found": False},
                    "then": {"task": "connection"},
                    "priority": 0,
                },
            }
        )
    return found


def suggest(reason: Dict[str, Any], policy: Optional["Policy"]) -> Optional[Dict]:
    """ "Make a rule from this" for one reason work is left: a draft rule (or an edit of
    the rule that asks), never saved until the person saves the policy."""

    code = reason["code"]
    if code.startswith("ask:"):
        rule = next(
            (r for r in (policy.rules if policy else []) if r["id"] == reason["rule"]),
            None,
        )
        if rule is None or rule.get("safety"):
            return None
        return {
            "label": "Draft an edit: decide instead of asking",
            "edit": {rule["id"]: {"outcome": "decide"}},
        }
    drafts = {
        "connection": {
            "id": "my-defer-no-connection",
            "title": "Defer landings that have no matching connection, until one exists",
            "outcome": "defer",
            "stage": "triage",
            "when": {"type": ["shortcut", "mirror"], "connection_found": False},
        },
        "destination": {
            "id": "my-accept-destinations",
            "title": "Land source groups where the recommender suggests",
            "outcome": "decide",
            "stage": "structure",
            "when": {"type": "destination", "recommended": True},
            "then": {"accept": "recommendation"},
        },
        "guided": {
            "id": "my-guided-as-tasks",
            "title": "Work done by hand becomes a manual task in Run",
            "outcome": "settle",
            "stage": "landing",
            "when": {"guided_steps": True},
            "then": {"task": True},
        },
    }
    if code == "guided" and policy is not None:
        existing = next(
            (r for r in policy.rules if (r.get("then") or {}).get("task")), None
        )
        if existing is not None:
            return {
                "label": "Draft an edit: make guided work tasks",
                "edit": {existing["id"]: {"outcome": "settle", "enabled": True}},
            }
    draft = drafts.get(code)
    if draft is None:
        return None
    return {"label": "Draft a rule from this", "rule": dict(draft, priority=0)}


def diff(old: Evaluation, new: Evaluation) -> Dict[str, Any]:
    """How many decisions and outcomes ``new`` changes compared to ``old``."""

    changed_decisions = 0
    for key in set(old.overlay) | set(new.overlay):
        a = (old.overlay.get(key) or {}).get("destination", {}).get("value")
        b = (new.overlay.get(key) or {}).get("destination", {}).get("value")
        if contract.canonical_json(a) != contract.canonical_json(b):
            changed_decisions += 1
    moved: Dict[str, int] = {}

    def shown(entry: Dict[str, Any]) -> str:
        # A guided task is shown as such: a rule that makes the work a task moves it
        # out of the decisions even when its outcome stays the same.
        if entry.get("task") and entry.get("outcome") in ("settle", "decide"):
            return "task"
        return entry.get("outcome") or "none"

    for op_id in set(old.outcomes) | set(new.outcomes):
        a = shown(old.outcomes.get(op_id) or {})
        b = shown(new.outcomes.get(op_id) or {})
        if a != b:
            key = f"{a}\u2192{b}"
            moved[key] = moved.get(key, 0) + 1
    return {
        "decisions": changed_decisions,
        "outcomes": sum(moved.values()),
        "moves": dict(sorted(moved.items(), key=lambda kv: -kv[1])),
    }


def simulate_counts(
    ops: List[Dict[str, Any]],
    evaluation: Evaluation,
    person: Any,
    asset_of: Optional[Callable[[Dict[str, Any]], Any]] = None,
) -> Dict[str, Any]:
    """Estimated strip counts if ``evaluation`` were saved, without re-planning: a
    question the policy answers counts as answered (planning confirms it on Save)."""

    from sempy_labs.migration._purview_to_fabric import _queues as queues

    overlay = evaluation.overlay
    tally = _Tally(asset_of)
    for op in ops:
        status = op.get("status")
        if status in _DONE:
            tally.add(op, None, {}, False, [], False)
            continue
        base = _base(op)
        review = None
        key = (base, "review")
        record = person.record(base, "review") if person is not None else None
        if record is not None and not is_reset(record):
            review = ((record.get("destination") or {}).get("value") or {}) or None
        elif key in overlay:
            review = overlay[key]["destination"]["value"]
        status_review = (
            (review or {}).get("status") if isinstance(review, dict) else None
        )
        if status_review not in ("deferred", "excluded"):
            status_review = None
        entry = evaluation.outcomes.get(op["op_id"]) or {}
        op_id = op["op_id"]
        asked = queues.questions(op) if status not in ("ready", "deferred") else []
        open_before = bool(asked)
        group = op.get("destination_group")
        chosen = (op_id, op.get("choice_aspect")) in overlay
        asked = [
            q
            for q in asked
            if not (
                (
                    q == "destination"
                    and (f"destmap:{group}", "destination_map") in overlay
                )
                or (q == "connection" and (op_id, "connection") in overlay)
                or (q.startswith(("choice:", "input:")) and chosen)
                or (q.startswith("input:") and (op_id, q[6:]) in overlay)
            )
        ]
        resolved = status == "ready" or (
            status == "needs_decision" and open_before and not asked
        )
        settled = entry.get("outcome") == "settle" and resolved
        tally.add(op, status_review, entry, settled, asked, resolved)
    return tally.result()


def checks(
    planner: Any, counts: Optional[Dict[str, int]] = None
) -> List[Dict[str, str]]:
    """Advice shown with the policy (never a decision): R77 classic glossary, R68 tag
    budget."""

    found: List[Dict[str, str]] = []
    objects = list((getattr(planner, "by_key", {}) or {}).values())
    classic = sum(
        1
        for o in objects
        if o.get("object_type") == "glossary_term" and o.get("experience") == "data_map"
    )
    unified = sum(1 for o in objects if o.get("object_type") == "term")
    if classic and not unified:
        found.append(
            {
                "id": "classic-glossary",
                "level": "warning",
                "text": (
                    f"{classic:,} glossary term(s) are still in the classic glossary. Run "
                    "Purview's classic-to-unified glossary migration first, then run a new "
                    "inventory, so terms are read from the Unified Catalog."
                ),
                "ref": "https://learn.microsoft.com/en-us/purview/unified-catalog-glossary-terms-migrate",
            }
        )
    new_tags = (counts or {}).get("new_tags") or 0
    if new_tags > 500:
        found.append(
            {
                "id": "tag-budget",
                "level": "warning",
                "text": (
                    f"The plan creates {new_tags:,} new Fabric tags (tenant limit 10,000). "
                    "Consider mapping only the top terms."
                ),
                "ref": "https://learn.microsoft.com/en-us/fabric/governance/tags-overview",
            }
        )
    return found


def rules_view(
    policy: Policy, evaluation: Optional[Evaluation]
) -> List[Dict[str, Any]]:
    """The rules as the Policy step shows them, with their reach."""

    out = []
    for rule in policy.rules:
        stats = (evaluation.stats.get(rule["id"]) if evaluation else None) or {}
        out.append(
            {
                "id": rule["id"],
                "title": rule["title"],
                "outcome": rule["outcome"],
                "outcome_text": OUTCOME_TEXT[rule["outcome"]],
                "stage": rule["stage"],
                "layer": rule["layer"],
                "enabled": rule["enabled"],
                "edited": rule.get("edited", False),
                "priority": rule["priority"],
                "params": rule["params"],
                "when": rule["when"],
                "then": rule["then"],
                "confidence": rule["confidence"],
                "rationale": rule.get("rationale"),
                "refs": rule.get("refs") or [],
                "matches": stats.get("matches", 0),
                "applies": stats.get("applies", 0),
                # The rows whose outcome this rule decided (it ranked first).
                "wins": stats.get("wins", 0),
                "groups": stats.get("groups", 0),
                # Operations it matched that a higher-ranked rule decided.
                "also": stats.get("also", 0),
                "exceptions": stats.get("exceptions", 0),
                "conflicts": stats.get("conflicts", 0),
            }
        )
    return out


def export(policy: Policy, name: Optional[str] = None, version: str = "1.0.0") -> str:
    """The effective policy as a profile (YAML) another migration can import."""

    import yaml

    rules = []
    for rule in policy.rules:
        clean = {
            k: rule[k]
            for k in RULE_FIELDS
            if k in rule and rule[k] not in (None, [], {})
        }
        clean["enabled"] = rule["enabled"]
        clean["outcome"] = rule["outcome"]
        clean["params"] = rule["params"]
        if not clean["params"]:
            clean.pop("params")
        rules.append(clean)
    base = policy.profile or {}
    data = {
        "schema": SCHEMA,
        "id": slug_key(name or f"{base.get('id', 'my')}-custom").replace("_", "-")[:80],
        "name": name or f"{base.get('name', 'My')} (customized)",
        "version": version,
        "publisher": "exported",
        "description": f"Exported from {policy.label}.",
        "structure": base.get("structure") or {},
        "mappings": policy.mappings,
        "rules": rules,
    }
    return yaml.safe_dump(data, sort_keys=False, allow_unicode=True)


def import_profile(text: str) -> Dict[str, Any]:
    """Validate an imported profile and return a policy value whose user rules are its
    rules (imported profiles are never trusted as code: data only, validated)."""

    data = parse(text)
    profile = validate(data)
    return {
        "profile": None,
        "edits": {},
        "user_rules": [
            {k: v for k, v in r.items() if k in RULE_FIELDS} for r in profile["rules"]
        ],
        "mappings": profile["mappings"],
        "imported": {
            "id": profile["id"],
            "version": profile["version"],
            "name": profile["name"],
        },
    }
