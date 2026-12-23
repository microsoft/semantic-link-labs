"""The destination map: where each source group lands in Fabric.

Operations that share a family (shortcut, mirror, ...) and a source account are
one *source group*. A person decides the group's Fabric destination once - a
domain, a workspace and (for shortcuts) a lakehouse, each existing or planned -
and every operation of the group inherits it. A decision on one operation, or a
rule, still wins; the map wins over the legacy default workspace.

The map is recorded as ordinary decisions (aspect ``destination_map``, subject
``destmap:<group>``), so it is versioned, attributed, undoable and diffable like
every other decision. This module is pure: it reads and writes no state, calls no
API, and is shared by planning, the widget and the agent surface.
"""

import re
from typing import Any, Dict, Iterable, List, Optional, Tuple

ASPECT = "destination_map"
SUBJECT_PREFIX = "destmap:"
HIGH, MEDIUM, LOW = "high", "medium", "low"
# Roles that may create items in a workspace; a Viewer is never recommended.
WRITER_ROLES = ("Admin", "Member", "Contributor")
SHORTCUT_KINDS = ("create_shortcut", "reuse_shortcut")
MIRROR_KINDS = ("create_mirror", "reuse_mirror", "update_mirror_tables", "start_mirror")
# More operations than this need an explicit confirmation to accept in bulk.
BULK_CONFIRM_OVER = 500

_ENVIRONMENTS = {
    "prod": "prod",
    "prd": "prod",
    "production": "prod",
    "dev": "dev",
    "development": "dev",
    "test": "test",
    "tst": "test",
    "uat": "test",
    "qa": "test",
    "stg": "stage",
    "stage": "stage",
    "staging": "stage",
}
_NOISE = {
    "the",
    "of",
    "and",
    "data",
    "fabric",
    "workspace",
    "ws",
    "lakehouse",
    "lh",
    "domain",
    "dom",
    "pv2fab",
    "p2f",  # Existing destination names can still use the former prefix.
    "lab",
    "wh",
    "dw",
}


def family(kind: Optional[str]) -> Optional[str]:
    if kind in SHORTCUT_KINDS:
        return "shortcut"
    if kind in MIRROR_KINDS:
        return "mirror"
    return None


def group_id(fam: str, source: Optional[str], account: Optional[str]) -> str:
    """The stable identity of a source group: ``shortcut|ADLS Gen2|account``."""

    return f"{fam}|{source or 'Other'}|{account or '-'}"


def parent_id(fam: str, source: Optional[str], collection: Optional[str]) -> str:
    """A Purview source group: a collection, whatever its sources
    (``collection|@pv2fab-lab-scale|*``). Assets without a collection group by source
    (``shortcut|@-|ADLS Gen2``). Accounts are the exceptions below it."""

    if collection:
        return f"collection|@{collection}|*"
    return f"{fam}|@-|{source or 'Other'}"


def is_parent(gid: str) -> bool:
    return gid.split("|")[1:2] != [] and gid.split("|")[1].startswith("@")


def collection_of(gid: str) -> Optional[str]:
    parts = gid.split("|")
    if len(parts) > 1 and parts[1].startswith("@") and parts[1] != "@-":
        return parts[1][1:]
    return None


def subject(gid: str) -> str:
    return SUBJECT_PREFIX + gid


def op_groups(
    op: Dict[str, Any], asset: Optional[Dict[str, Any]]
) -> Tuple[Optional[str], Optional[str]]:
    """``(source group, account)`` of a landing operation (``asset`` is its canonical
    asset): the group is the Purview collection and source; the account is an exception
    key below it."""

    from sempy_labs.migration._purview_to_fabric._queues import host_of

    fam = family(op.get("kind"))
    if fam is None:
        return None, None
    asset = asset or {}
    from sempy_labs.migration._purview_to_fabric._coverage import source_for_type

    source = asset.get("source") or source_for_type(
        asset.get("source_type"), asset.get("qualified_name")
    )
    collection = (asset.get("payload") or {}).get("collectionId")
    return (
        parent_id(fam, source, collection),
        group_id(fam, source, host_of(asset.get("qualified_name"))),
    )


def op_group(op: Dict[str, Any], asset: Optional[Dict[str, Any]]) -> Optional[str]:
    return op_groups(op, asset)[0]


def tokens(
    name: Optional[str], ignore: Iterable[str] = ()
) -> Tuple[List[str], Optional[str]]:
    """Comparable tokens of a name and its environment (``-prod`` / ``_dev``), if any.

    ``ignore`` are tokens that say nothing in this tenant (see :func:`shared_tokens`).
    """

    text = re.sub(r"([a-z])([A-Z])", r"\1 \2", str(name or ""))
    parts = [p for p in re.split(r"[^A-Za-z0-9]+", text.casefold()) if p]
    environment = None
    kept = []
    for part in parts:
        if part in _ENVIRONMENTS:
            environment = _ENVIRONMENTS[part]
        elif part not in _NOISE and part not in ignore:
            kept.append(part)
    return kept, environment


def shared_tokens(
    sources: Iterable[Optional[str]],
    destinations: Iterable[Optional[str]],
    share: float = 0.5,
    minimum: int = 3,
) -> frozenset:
    """Tokens most source groups *and* most Fabric destinations carry, like a company
    prefix ('contoso'): they match everything, so they are ignored (IDF-like).

    A token is shared when it is in at least ``share`` of the source names and of the
    destination names, and each side has at least ``minimum`` names."""

    def counts(names):
        names = [n for n in names if n]
        found: Dict[str, int] = {}
        for name in names:
            for token in set(tokens(name)[0]):
                found[token] = found.get(token, 0) + 1
        return found, len(names)

    src, n_src = counts(sources)
    dst, n_dst = counts(destinations)
    if n_src < minimum or n_dst < minimum:
        return frozenset()
    return frozenset(
        token
        for token, n in src.items()
        if n >= share * n_src and dst.get(token, 0) >= share * n_dst
    )


def _token_match(a: str, b: str) -> float:
    if a == b:
        return 1.0
    short, long_ = sorted((a, b), key=len)
    # An abbreviation: 'fin' for 'finance', 'hr' for 'humanresources'.
    if len(short) >= 2 and long_.startswith(short):
        return 0.8 if len(short) >= 3 else 0.6
    return 0.0


def similarity(a: Optional[str], b: Optional[str], ignore: Iterable[str] = ()) -> float:
    """0..1 token similarity that ignores noise words, case, separators and environments."""

    ta, _ = tokens(a, ignore)
    tb, _ = tokens(b, ignore)
    if not ta or not tb:
        return 0.0
    if ta == tb:
        return 1.0
    scores = [max(_token_match(x, y) for y in tb) for x in ta]
    scores_back = [max(_token_match(x, y) for y in ta) for x in tb]
    return round((sum(scores) / len(ta) + sum(scores_back) / len(tb)) / 2, 3)


def _confidence(score: float, env_mismatch: bool) -> Optional[str]:
    level = (
        HIGH
        if score >= 0.95
        else MEDIUM if score >= 0.7 else LOW if score >= 0.45 else None
    )
    if level and env_mismatch:
        # 'sales-dev' is not where 'Sales-prod' data belongs: never above Low.
        return LOW if level != LOW else None
    return level


def _match_reason(hint: str, name: Optional[str], score: float, ignore) -> str:
    """Why this candidate: it names the candidate and the words it shares with the
    source, so a partial match never reads as if the names were the same."""

    if score >= 0.95:
        return f"Its name matches '{hint}'"
    shared = [w for w in tokens(name, ignore)[0] if w in set(tokens(hint, ignore)[0])]
    return f"'{name}' is the closest name to '{hint}'" + (
        f" (both say '{' '.join(shared)}')" if shared else ""
    )


def best_matches(
    hints: Iterable[str],
    candidates: Iterable[Dict[str, Any]],
    limit: int = 5,
    ignore: Iterable[str] = (),
) -> List[Dict[str, Any]]:
    """Candidates (``{id, name}``) ranked by their best similarity to any hint."""

    hints = [h for h in hints if h]
    ranked = []
    for candidate in candidates:
        best, why = 0.0, None
        for hint in hints:
            score = similarity(hint, candidate.get("name"), ignore)
            if score > best:
                best, why = score, hint
        if not why:
            continue
        env_a = tokens(why)[1]
        env_b = tokens(candidate.get("name"))[1]
        mismatch = bool(env_a and env_b and env_a != env_b)
        confidence = _confidence(best, mismatch)
        if confidence:
            ranked.append(
                {
                    "id": candidate.get("id"),
                    "name": candidate.get("name"),
                    "score": best,
                    "confidence": confidence,
                    "reason": _match_reason(why, candidate.get("name"), best, ignore)
                    + (" (but is another environment)" if mismatch else ""),
                    "env": env_b,
                }
            )
    order = {HIGH: 0, MEDIUM: 1, LOW: 2}
    env_rank = {"prod": 0, None: 1}
    ranked.sort(
        key=lambda r: (
            order[r["confidence"]],
            -r["score"],
            env_rank.get(r["env"], 2),
            str(r["name"]),
        )
    )
    if len(ranked) > 1 and ranked[0]["confidence"] == HIGH:
        tied = [r for r in ranked if r["score"] == ranked[0]["score"]]
        if len(tied) > 1:
            # Several equally good names ('Finance-Prod' and 'Finance-Dev'): a person decides.
            others = ", ".join(r["name"] for r in tied[1:3])
            ranked[0]["confidence"] = MEDIUM
            ranked[0]["reason"] += f"; {others} match equally well"
    for r in ranked:
        r.pop("env", None)
    return ranked[:limit]


def writable(workspace: Dict[str, Any]) -> bool:
    role = workspace.get("role")
    return role is None or role in WRITER_ROLES


VIEW_ONLY_NOTE = "View only: someone with write will need to run it"


def prefer_writable(
    matches: List[Dict[str, Any]], workspaces: List[Dict[str, Any]]
) -> Optional[Dict[str, Any]]:
    """The best match, a writable workspace first among equally good ones; a
    View-only one is marked ``view_only`` with a note in its reason."""

    if not matches:
        return None
    roles = {w.get("id"): w for w in workspaces}
    top = matches[0]
    for m in matches:
        if m["score"] != top["score"]:
            break
        if writable(roles.get(m["id"]) or {}):
            return m
    top = dict(top, view_only=True)
    top["reason"] = f"{top['reason']}; {VIEW_ONLY_NOTE.lower()}"
    return top


def recommend(
    hints: Iterable[str],
    domains: List[Dict[str, Any]],
    workspaces: List[Dict[str, Any]],
    lakehouses: Optional[List[Dict[str, Any]]] = None,
    ignore: Iterable[str] = (),
) -> Dict[str, Any]:
    """A recommended domain, workspace and lakehouse for a source group, each with a
    confidence and a reason; ``None`` where nothing is credible (create new instead).

    Workspaces: those in the recommended domain first, and of equally good matches
    one the person can write to. A Viewer workspace that matches by name may be
    recommended too (the person decides where data lands; someone with write runs
    it), marked ``view_only``. A Low recommendation is shown but never pre-applied.
    """

    hints = list(hints)
    domain = next(iter(best_matches(hints, domains, 1, ignore)), None)
    pool = [w for w in workspaces if writable(w)]
    in_domain = [w for w in pool if domain and w.get("domainId") == domain["id"]]
    seen_in_domain = [
        w for w in workspaces if domain and w.get("domainId") == domain["id"]
    ]
    workspace = prefer_writable(
        best_matches(hints, seen_in_domain or workspaces, 5, ignore), workspaces
    )
    if workspace is None and in_domain and domain and domain["confidence"] == HIGH:
        # One workspace in the matching domain is a reasonable, if weaker, answer.
        only = in_domain[0] if len(in_domain) == 1 else None
        if only:
            workspace = {
                "id": only["id"],
                "name": only["name"],
                "score": 0.5,
                "confidence": MEDIUM,
                "reason": f"The only workspace in the domain '{domain['name']}' you can write to",
            }
    lakehouse = (
        next(iter(best_matches(hints, lakehouses, 1, ignore)), None)
        if lakehouses
        else None
    )
    return {"domain": domain, "workspace": workspace, "lakehouse": lakehouse}


def lakehouse_name(hint: str) -> str:
    """A lakehouse name derived from a collection or source name: ``lh_finance``."""

    words = re.findall(r"[a-z0-9]+", (hint or "").casefold())
    return "lh_" + "_".join(words) if words else "lh_landing"


def cap_confidence(level: Optional[str], ceiling: str) -> str:
    """``level`` but no higher than ``ceiling``."""

    order = {HIGH: 0, MEDIUM: 1, LOW: 2}
    return max(level or ceiling, ceiling, key=lambda c: order[c])


def overall(rec: Dict[str, Any]) -> Optional[str]:
    """The weakest confidence among the parts that were recommended."""

    order = {HIGH: 0, MEDIUM: 1, LOW: 2}
    levels = [rec[k]["confidence"] for k in ("workspace", "lakehouse") if rec.get(k)]
    if not levels:
        return None
    return max(levels, key=lambda c: order[c])


def may_bulk_accept(rec_confidence: Optional[str]) -> bool:
    """Only a High recommendation is ever applied without the person choosing it."""

    return rec_confidence == HIGH


def needs_confirmation(count: int) -> bool:
    return count > BULK_CONFIRM_OVER


# -- the map as decisions -------------------------------------------------------------------
def entry(decisions: Any, gid: str) -> Optional[Dict[str, Any]]:
    """The recorded destination of a source group, or None."""

    value = decisions.get(subject(gid), ASPECT)
    return value if isinstance(value, dict) and value else None


def workspace_names(decisions: Any) -> Dict[str, str]:
    """Workspace display names recorded in destination decisions, by lowercase ID.

    Names a workspace the person cannot read in Fabric (or one Fabric does not
    return) the way Explore shows it, instead of its raw ID.
    """

    names: Dict[str, str] = {}
    try:
        values = decisions.subjects(ASPECT).values()
    except Exception:
        return names
    for value in values:
        ws = value.get("workspace") if isinstance(value, dict) else None
        if isinstance(ws, dict) and ws.get("id") and ws.get("name"):
            names.setdefault(str(ws["id"]).lower(), str(ws["name"]))
    return names


def planned_workspace(value: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """``{"name", "capacity_id", "domain_id"}`` when the entry creates a workspace."""

    ws = (value or {}).get("workspace") or {}
    return ws.get("new")


def planned_lakehouse(value: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    lh = (value or {}).get("lakehouse") or {}
    return lh.get("new")


def validate(value: Any) -> Optional[str]:
    """Why a destination-map value is not acceptable, or None."""

    if not isinstance(value, dict):
        return "The destination must be an object."
    ws = value.get("workspace")
    if not isinstance(ws, dict) or not (ws.get("id") or ws.get("new")):
        return "Choose a workspace (existing or new)."
    new = ws.get("new")
    if new is not None:
        if not str(new.get("name") or "").strip():
            return "A new workspace needs a name."
        if not new.get("capacity_id"):
            return "A new workspace needs a capacity."
    lh = value.get("lakehouse")
    if lh is not None and not (lh.get("id") or (lh.get("new") or {}).get("name")):
        return "Choose a lakehouse (existing or new) or leave it out."
    return None


def summarize(value: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Display parts of an entry: names and whether each part is planned."""

    value = value or {}
    ws = value.get("workspace") or {}
    lh = value.get("lakehouse") or {}
    return {
        "domain": (value.get("domain") or {}).get("name"),
        "workspace": ws.get("name") or (ws.get("new") or {}).get("name"),
        "workspace_new": bool(ws.get("new")),
        "lakehouse": lh.get("name") or (lh.get("new") or {}).get("name"),
        "lakehouse_new": bool(lh.get("new")),
    }
