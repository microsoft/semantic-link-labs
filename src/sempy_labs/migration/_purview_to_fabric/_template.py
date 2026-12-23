"""The target architecture template (FR-86) and the governance/functional split (FR-87).

The template is an editable input, shown before the Worklist, that turns the Purview
estate into recommendations: which governance domains become Fabric domains or
subdomains, which are left out, and which workspaces and lakehouses source groups land
in. Its defaults follow the reference architecture:

- a level 1 governance domain becomes a Fabric domain, level 2 a subdomain, and level 3
  and deeper a tag (or a folder); a sub-area with its own certifiers is promoted to a
  domain; draft or test domains are left out;
- Dev and Test collections land in stage workspaces;
- one governance workspace per domain, ``ws-gov-<domain>``, is the intended home of what
  is about data (source registration, glossary, data quality: all "coming later" today,
  so nothing is written for them), and functional workspaces hold the data itself
  (mirrors, shortcuts, lakehouses);
- collections are grouped by metadata visibility (their collection), as scan owners are
  not read.

Every outcome is a recommendation with the rule that produced it; nothing is applied
until a person accepts it (AC-86.2, AC-86.5). Edits are recorded as decisions with their
author and time (AC-86.1). Glossaries, terms, classifications, data products and CDEs
have no rule here and are never projected (AC-84.6).
"""

import re
from typing import Any, Dict, List, Optional, Tuple

SUBJECT = "template|target"
ASPECT = "template"

DEFAULTS: Dict[str, Any] = {
    "level1": "domain",
    "level2": "subdomain",
    "level3": "tag",
    "promote_certified": True,
    "left_out_statuses": ["Draft", "Test"],
    "stage_tokens": ["dev", "test", "uat", "qa"],
    "functional_workspace": "ws-{domain}",
    "stage_workspace": "ws-{domain}-{stage}",
    "governance_workspace": "ws-gov-{domain}",
    "lakehouse": "lh_{source}",
    "grouping": "visibility",
}
FIELDS: Tuple[Tuple[str, str, str], ...] = (
    ("level1", "Level 1 governance domain", "choice"),
    ("level2", "Level 2 governance domain", "choice"),
    ("level3", "Level 3 and deeper", "choice"),
    ("promote_certified", "A sub-area with its own certifiers", "bool"),
    ("left_out_statuses", "Domains left out (status or name)", "list"),
    ("stage_tokens", "Dev and Test collections (name words)", "list"),
    ("functional_workspace", "Functional workspace (data)", "pattern"),
    ("stage_workspace", "Stage workspace", "pattern"),
    ("governance_workspace", "Governance workspace (about data)", "pattern"),
    ("lakehouse", "Lakehouse", "pattern"),
)
CHOICES = {
    "level1": ("domain", "subdomain"),
    "level2": ("subdomain", "domain"),
    "level3": ("tag", "folder", "defer"),
}
# Governance concepts Fabric cannot receive yet: kept, with this intended home.
GOVERNANCE_HOME = ("source registration", "glossary", "data quality")


def slug(name: Any) -> str:
    return re.sub(r"[^a-z0-9]+", "-", str(name or "").casefold()).strip("-") or "x"


def validate(value: Any) -> Optional[str]:
    """Why a template value is not acceptable, or None (AC-56.2)."""

    if not isinstance(value, dict):
        return "The template must be an object."
    unknown = set(value) - set(DEFAULTS)
    if unknown:
        return f"Unknown template fields: {', '.join(sorted(unknown))}."
    for key, allowed in CHOICES.items():
        if key in value and value[key] not in allowed:
            return f"'{key}' must be one of {', '.join(allowed)}."
    for key in ("functional_workspace", "stage_workspace", "governance_workspace"):
        if key in value and "{domain}" not in str(value[key]):
            return f"'{key}' must contain {{domain}}."
    if "lakehouse" in value and "{source}" not in str(value["lakehouse"]):
        return "'lakehouse' must contain {source}."
    if "stage_workspace" in value and "{stage}" not in str(value["stage_workspace"]):
        return "'stage_workspace' must contain {stage}."
    for key in ("left_out_statuses", "stage_tokens"):
        if key in value and not (
            isinstance(value[key], list) and all(isinstance(v, str) for v in value[key])
        ):
            return f"'{key}' must be a list of words."
    if "promote_certified" in value and not isinstance(
        value["promote_certified"], bool
    ):
        return "'promote_certified' must be true or false."
    return None


class Template:
    """The effective template: the defaults with the recorded edits on top."""

    def __init__(self, recorded: Optional[Dict[str, Any]] = None, provenance=None):
        self.recorded = dict(recorded or {})
        self.values = dict(DEFAULTS, **self.recorded)
        self.provenance = provenance or {}

    @classmethod
    def of(cls, decisions: Any) -> "Template":
        value = decisions.get(SUBJECT, ASPECT) if decisions is not None else None
        record = decisions.record(SUBJECT, ASPECT) if value else None
        return cls(
            value if isinstance(value, dict) else None,
            (record or {}).get("provenance"),
        )

    def is_default(self, key: str) -> bool:
        return key not in self.recorded

    # -- domains --------------------------------------------------------------------------
    def left_out(self, obj: Dict[str, Any]) -> Optional[str]:
        """Why a governance domain is not migrated (draft or test), or None."""

        payload = obj.get("payload") or {}
        words = {w.casefold() for w in self.values["left_out_statuses"]}
        status = str(payload.get("status") or "")
        if status.casefold() in words:
            return f"its status is {status}"
        tokens = set(re.findall(r"[a-z0-9]+", str(obj.get("name") or "").casefold()))
        hit = sorted(tokens & words)
        return f"its name says '{hit[0]}'" if hit else None

    def domain_rule(self, level: int, has_certifiers: bool) -> Tuple[str, str]:
        """``(rule, reason)``: ``domain``, ``subdomain``, ``promote``, ``tag``,
        ``folder`` or ``defer`` for a governance domain at ``level``."""

        if level <= 2:
            rule = self.values["level1" if level <= 1 else "level2"]
            what = "a Fabric subdomain" if rule == "subdomain" else "a Fabric domain"
            return rule, f"Template: level {max(level, 1)} becomes {what}"
        if has_certifiers and self.values["promote_certified"]:
            return (
                "promote",
                "Template: a sub-area with its own certifiers is promoted to a domain",
            )
        rule = self.values["level3"]
        return rule, (
            f"Template: level {level} becomes a "
            + {"tag": "tag", "folder": "folder", "defer": "kept item (deferred)"}[rule]
            + " (Fabric has domains and subdomains only)"
        )

    # -- workspaces -----------------------------------------------------------------------
    def stage_of(self, name: Any) -> Optional[str]:
        tokens = re.findall(r"[a-z0-9]+", str(name or "").casefold())
        wanted = [t.casefold() for t in self.values["stage_tokens"]]
        return next((t for t in tokens if t in wanted), None)

    def functional_workspace(self, domain: str, stage: Optional[str] = None) -> str:
        if stage:
            return self.values["stage_workspace"].format(
                domain=slug(domain), stage=slug(stage)
            )
        return self.values["functional_workspace"].format(domain=slug(domain))

    def governance_workspace(self, domain: str) -> str:
        return self.values["governance_workspace"].format(domain=slug(domain))

    def lakehouse(self, source: str) -> str:
        words = re.findall(r"[a-z0-9]+", str(source or "").casefold())
        return self.values["lakehouse"].format(source="_".join(words) or "landing")

    # -- views ----------------------------------------------------------------------------
    def view(self) -> Dict[str, Any]:
        return {
            "fields": [
                {
                    "key": key,
                    "label": label,
                    "kind": kind,
                    "value": self.values[key],
                    "default": DEFAULTS[key],
                    "is_default": self.is_default(key),
                    "choices": list(CHOICES.get(key, ())),
                }
                for key, label, kind in FIELDS
            ],
            "edited_by": self.provenance.get("actor"),
            "edited_at": self.provenance.get("decided_at"),
            "governance_home": list(GOVERNANCE_HOME),
        }


def preview(
    template: Template,
    domains: List[Dict[str, Any]],
    groups: List[Dict[str, Any]],
    offset: int = 0,
    page: int = 25,
) -> Dict[str, Any]:
    """The resulting tree, Fabric domain > workspace > lakehouse, bounded and paged
    with totals (AC-86.4). ``domains``: ``{name, rule, reason, planned, level}``;
    ``groups``: ``{label, domain, workspace, workspace_new, lakehouse, lakehouse_new,
    rule_workspace, rule_lakehouse, stage}``, where ``rule_*`` is what the template
    names; an existing workspace or lakehouse that differs is kept and shown with it."""

    tree: Dict[str, Dict[str, Any]] = {}
    left_out = []
    stages = 0
    for d in domains:
        if d["rule"] in ("left_out", "defer"):
            left_out.append({"name": d["name"], "reason": d["reason"]})
            continue
        node = tree.setdefault(
            d["name"],
            {
                "name": d["name"],
                "rule": d["rule"],
                "planned": d.get("planned"),
                "governance": template.governance_workspace(d["name"]),
                "workspaces": {},
            },
        )
        node["rule"], node["planned"] = d["rule"], d.get("planned")
    for g in groups:
        name = g.get("domain") or "No domain"
        node = tree.setdefault(
            name,
            {
                "name": name,
                "rule": "none",
                "planned": False,
                "governance": (
                    template.governance_workspace(name) if g.get("domain") else None
                ),
                "workspaces": {},
            },
        )
        ws = node["workspaces"].setdefault(
            g.get("workspace") or "(not chosen)",
            {
                "name": g.get("workspace") or "(not chosen)",
                "planned": bool(g.get("workspace_new")),
                "lakehouses": {},
                "sources": [],
                "rules": set(),
            },
        )
        # A rule's name that differs from an existing (or decided) workspace: the
        # existing one is kept, and the preview says what the rule would produce.
        rule_ws = g.get("rule_workspace")
        if (
            rule_ws
            and not ws["planned"]
            and rule_ws.casefold() != ws["name"].casefold()
        ):
            ws["rules"].add(rule_ws)
        if g.get("lakehouse"):
            rule_lh = g.get("rule_lakehouse")
            kept = (
                rule_lh
                if rule_lh
                and not g.get("lakehouse_new")
                and rule_lh.casefold() != g["lakehouse"].casefold()
                else None
            )
            prev = ws["lakehouses"].get(g["lakehouse"])
            ws["lakehouses"][g["lakehouse"]] = (
                bool(g.get("lakehouse_new")),
                kept or (prev[1] if prev else None),
            )
        ws["sources"].append(g.get("label"))
        if g.get("stage"):
            stages += 1
    nodes = sorted(tree.values(), key=lambda n: (n["name"] == "No domain", n["name"]))
    shown = []
    for node in nodes[offset:][:page]:
        shown.append(
            dict(
                node,
                workspaces=[
                    dict(
                        w,
                        lakehouses=[
                            {"name": k, "planned": v[0], "rule": v[1]}
                            for k, v in sorted(w["lakehouses"].items())
                        ][:10],
                        rules=sorted(w["rules"])[:3],
                        sources=w["sources"][:5],
                        sources_total=len(w["sources"]),
                    )
                    for w in sorted(
                        node["workspaces"].values(), key=lambda w: w["name"]
                    )
                ][:10],
                workspaces_total=len(node["workspaces"]),
            )
        )
    levels = [d.get("level") or 0 for d in domains]
    return {
        "domains": shown,
        "domains_total": len(nodes),
        "offset": offset,
        "page": page,
        "left_out": left_out[:20],
        "left_out_total": len(left_out),
        "planned_creates": sum(1 for n in nodes if n.get("planned"))
        + sum(1 for n in nodes for w in n["workspaces"].values() if w["planned"])
        + sum(
            1
            for n in nodes
            for w in n["workspaces"].values()
            for planned, _ in w["lakehouses"].values()
            if planned
        ),
        # What the rules apply to, so a rule with nothing to act on says so.
        "applies": {
            "level2": sum(1 for x in levels if x == 2),
            "level3": sum(1 for x in levels if x > 2),
            "stage": stages,
            "sources": len(groups),
            "fields": {
                "level1": sum(1 for x in levels if x == 1),
                "level2": sum(1 for x in levels if x == 2),
                "level3": sum(1 for x in levels if x > 2),
                "promote_certified": sum(
                    1
                    for d in domains
                    if (d.get("level") or 0) > 2 and d.get("certifiers")
                ),
                "left_out_statuses": sum(1 for d in domains if d["rule"] == "left_out"),
                "stage_tokens": stages,
                "functional_workspace": sum(
                    1 for g in groups if g.get("domain") and not g.get("stage")
                ),
                "stage_workspace": stages,
                "governance_workspace": 0,
                "lakehouse": sum(1 for g in groups if g.get("rule_lakehouse")),
            },
        },
    }


def _rule_of(op: Dict[str, Any], template: "Template") -> Optional[str]:
    """What ``template`` makes of a domain operation the person has not decided, or
    None when the operation does not carry what the template reads."""

    level = op.get("source_level")
    if not level:
        return None
    choice = op.get("choice")
    if op.get("choice_aspect") == "template_rule" and choice == "leave_out":
        return None
    if choice not in (None, "", "migrate"):
        return None
    if choice != "migrate" and template.left_out(
        {"name": op.get("source_label"), "payload": {"status": op.get("source_status")}}
    ):
        return "left_out"
    rule = template.domain_rule(level, bool(op.get("source_certifiers")))[0]
    return {"folder": "defer", "flatten": "subdomain", "promote": "domain"}.get(
        rule, rule
    )


def domain_entries(
    ops: List[Dict[str, Any]], template: Optional["Template"] = None
) -> List[Dict[str, Any]]:
    """What each planned governance domain becomes, from the plan's domain operations:
    ``{name, rule, reason, planned, level}``. With ``template``, what the person has
    not decided follows that template's rules (an unsaved preview, AC-86.4)."""

    entries = []
    for op in ops:
        if op.get("kind") not in ("create_domain", "reuse_domain"):
            continue
        rec = op.get("recommendation") or {}
        choice = op.get("choice")
        aspect = op.get("choice_aspect")
        dest = op.get("destination") or {}
        name = dest.get("name") or op.get("destination_label") or op.get("title")
        if aspect == "template_rule":
            rule = "migrate" if choice == "migrate" else "left_out"
        elif aspect == "hierarchy":
            rule = choice or rec.get("value") or "defer"
            rule = {"flatten": "subdomain", "promote": "domain"}.get(rule, rule)
        else:
            rule = "subdomain" if dest.get("parent") else "domain"
        if rule == "migrate":
            rule = "subdomain" if dest.get("parent") else "domain"
        reason = rec.get("reason") or op.get("template_reason")
        recomputed = _rule_of(op, template) if template is not None else None
        if recomputed is not None and (
            op.get("kind") == "create_domain" or recomputed == "left_out"
        ):
            if recomputed != rule:
                reason = None
            rule = recomputed
        if rule == "left_out" and not reason:
            reason = "Template: draft and test domains are not migrated"
        if not reason and rule in ("domain", "subdomain", "tag", "defer"):
            reason = (template or Template()).domain_rule(
                op.get("source_level") or (2 if rule == "subdomain" else 1), False
            )[1]
        entries.append(
            {
                "name": name,
                "rule": rule,
                "reason": reason
                or (
                    "Template: level 2 becomes a Fabric subdomain"
                    if rule == "subdomain"
                    else "Template: level 1 becomes a Fabric domain"
                ),
                "planned": op.get("kind") == "create_domain"
                and rule in ("domain", "subdomain"),
                "decided": bool(choice) or aspect not in ("template_rule", "hierarchy"),
                "level": op.get("source_level"),
                "certifiers": bool(op.get("source_certifiers")),
                "op_id": op.get("op_id"),
            }
        )
    return entries
