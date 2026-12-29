"""Plan > Explore (UX v3): one list of the plan seen through a lens.

By source (Purview collection > source account), by destination (Fabric domain >
workspace > item) or by concept (governance domains, terms, classifications, tags,
labels, owners and access). The same page of items or changes is filtered by the node
chosen in the lens tree; the node's header card carries its mapping and actions.

Everything here reads the plan. Selections ("Select all N matching") are resolved
again in the notebook and refused when they changed since they were shown.
"""

from typing import Any, Dict, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric import _glance as glance
from sempy_labs.migration._purview_to_fabric import _outcomes as outcomes
from sempy_labs.migration._purview_to_fabric import _queues as queues
from sempy_labs.migration._purview_to_fabric._decision_flow import decision_source

SRC_GOV = "@gov"
SRC_OTHER = "@other"
LENSES = ("source", "destination", "concept")
# Concept nodes: what they are, and which changes belong to them.
_ACCESS = (
    "assign_domain_role",
    "set_domain_certifiers",
    "set_domain_contributors",
    "assign_workspace_role",
)
CONCEPT_NODES: List[Tuple[str, str, str, Tuple[str, ...]]] = [
    (
        "governance_domain",
        "Governance domains",
        "purview_domain",
        (
            "create_domain",
            "reuse_domain",
            "set_domain_description",
            "assign_workspace_domain",
            "delete_domain",
            "restore_domain_description",
            "restore_workspace_domain",
        ),
    ),
    ("glossary_terms", "Glossary terms", "glossary", ()),
    ("classifications", "Classifications", "classification", ()),
    (
        "tags",
        "Tags",
        "tag",
        (
            "create_tag",
            "reuse_tag",
            "apply_item_tags",
            "remove_item_tags",
            "delete_tag",
        ),
    ),
    (
        "labels",
        "Sensitivity labels",
        "sensitivity_label",
        ("set_item_label", "manual_label", "set_domain_default_label"),
    ),
    ("access", "Owners and access roles", "owner", _ACCESS),
    ("data_products", "Data products", "data_product", ()),
    ("critical_data_elements", "Critical data elements", "critical_data_element", ()),
]
_CONCEPT_KIND = {k: node for node, _, _, kinds in CONCEPT_NODES for k in kinds}
# Item-level concepts listed by the concept page (the others are changes only).
CONCEPT_ITEMS = (
    "governance_domain",
    "glossary_terms",
    "classifications",
    "data_products",
    "critical_data_elements",
)
_PARAM_KEYS = (
    "mode",
    "query",
    "curation",
    "status",
    "coll",
    "ckind",
    "outcome",
    "source",
    "dest",
    "by",
    "kind",
    "rule",
    "overrides",
    "group",
    "lens",
    "src",
    "concept_only",
)


def concept_node_of(kind: Optional[str]) -> Optional[str]:
    return _CONCEPT_KIND.get(str(kind or ""))


class ExploreMixin:
    """Lens trees, node cards, expandable items and matching selections."""

    # -- what belongs where ------------------------------------------------------------
    def _plan_key(self) -> Any:
        ctx = self._ctx
        return (
            (
                ctx.plan.get("plan_id"),
                ctx.plan.get("revision"),
                id(ctx.ops),
                len(self.rows),
            )
            if ctx is not None
            else None
        )

    def _src_of(self) -> Dict[str, Tuple[str, str, Optional[str], Optional[str]]]:
        """Each change's Purview source: ``(collection gid, collection, account gid,
        account)``. A change about an asset without a landing of its own (its
        description, tags) belongs where the asset's landing does."""

        key = self._plan_key()
        cached = getattr(self, "_src_cache", None)
        if cached is not None and cached[0] == key:
            return cached[1]
        found: Dict[str, Tuple[str, str, Optional[str], Optional[str]]] = {}
        by_key: Dict[str, Tuple[str, str, Optional[str], Optional[str]]] = {}
        later = []
        for row in self.rows or []:
            gid = row.get("destination_group")
            if not gid:
                later.append(row)
                continue
            acct = row.get("destination_account")
            parts = str(acct or "").split("|")
            name = (
                f"{parts[2]} \u00b7 {parts[1]}"
                if len(parts) > 2 and parts[2] not in ("", "-")
                else None
            )
            path = (
                gid,
                str(row.get("destination_group_label") or gid.split("|")[-1]),
                acct if name else None,
                name,
            )
            found[row["op_id"]] = path
            for k in self._op_of(row).get("source_keys") or []:
                by_key.setdefault(k, path)
        for row in later:
            keys = self._op_of(row).get("source_keys") or []
            path = next((by_key[k] for k in keys if k in by_key), None)
            if path is None:
                path = (
                    (SRC_GOV, "Governance and domains", None, None)
                    if concept_node_of(row.get("kind"))
                    else (SRC_OTHER, "Other sources", None, None)
                )
            found[row["op_id"]] = path
        self._src_cache = (key, found)
        return found

    def _src_match(self, op_id: str, src: str) -> bool:
        path = self._src_of().get(op_id)
        return bool(path) and src in (path[0], path[2])

    def _is_concept_change(self, row: Dict[str, Any], ckind: str) -> bool:
        node = concept_node_of(row.get("kind"))
        return bool(node) and (not ckind or ckind == node)

    # -- items and their changes -------------------------------------------------------
    def _change_brief(self, row: Dict[str, Any], of: Dict[str, str]) -> Dict[str, Any]:
        return {
            "op": row["op_id"],
            "kind": row.get("kind"),
            "title": glance.short_text(str(row.get("title") or ""), 120),
            "dest": glance.short_text(str(row.get("destination_label") or ""), 90),
            "outcome": of.get(row["op_id"])
            or outcomes.outcome_of_status(row.get("status")),
            "decision_source": decision_source(row),
            "decision_actor": row.get("decision_actor"),
            "policy": row.get("policy"),
            "rule": row.get("rule"),
            "overrides_rule": row.get("overrides_rule"),
            "overrides_rule_title": row.get("overrides_rule_title"),
            "handed": row.get("handed"),
        }

    def _item_changes(self, rows: List[Dict[str, Any]]) -> Dict[str, Any]:
        """An item's own changes (expanded under its row) and what they add up to."""

        seen = set()
        unique = []
        for r in rows:
            if r["op_id"] not in seen:
                seen.add(r["op_id"])
                unique.append(r)
        of = self._change_outcomes()
        primary = self._primary_row(unique)
        return {
            "changes": [self._change_brief(r, of) for r in unique[:40]],
            "changes_n": len(unique),
            "ops": [r["op_id"] for r in unique[:500]],
            "primary_kind": (primary or {}).get("kind"),
        }

    # -- trees -------------------------------------------------------------------------
    def _explore_tree(self, lens: str) -> Dict[str, Any]:
        key = (self._plan_key(), lens)
        cached = getattr(self, "_xtree_cache", None)
        if cached is not None and cached[0] == key:
            return cached[1]
        of = self._change_outcomes()

        def outcome(row):
            return of.get(row["op_id"]) or outcomes.outcome_of_status(row.get("status"))

        nodes: Dict[str, Dict[str, Any]] = {}

        def bump(node, row):
            node["count"] += 1
            node["needs"] += outcome(row) == "needs"

        if lens == "source":
            src = self._src_of()
            for row in self.rows or []:
                gid, label, acct, name = src.get(row["op_id"]) or (
                    SRC_OTHER,
                    "Other sources",
                    None,
                    None,
                )
                top = nodes.setdefault(
                    gid,
                    {
                        "id": gid,
                        "n": label,
                        "count": 0,
                        "needs": 0,
                        "i": "folder" if not gid.startswith("@") else "database",
                        "kids": {},
                    },
                )
                bump(top, row)
                if acct:
                    kid = top["kids"].setdefault(
                        acct,
                        {
                            "id": acct,
                            "n": name,
                            "count": 0,
                            "needs": 0,
                            "i": glance.source_icon(acct.split("|")[1]),
                        },
                    )
                    bump(kid, row)
            special = {SRC_GOV: 1, SRC_OTHER: 2}
            ordered = sorted(
                nodes.values(),
                key=lambda n: (special.get(n["id"], 0), -n["count"], n["n"]),
            )
        elif lens == "destination":
            crumbs: Dict[Any, Any] = {}
            new_ws, new_lh = self._planned_new()
            for row in self.rows or []:
                path = self._dest_path(row, crumbs)
                level = nodes
                text = ""
                for depth, name in enumerate(path):
                    text = f"{text} \u203a {name}" if text else name
                    node = level.setdefault(
                        name,
                        {
                            "id": text,
                            "n": name,
                            "count": 0,
                            "needs": 0,
                            "i": ("fabric_domain", "workspace", "lakehouse")[
                                min(depth, 2)
                            ],
                            "kids": {},
                            "new": (depth == 1 and name in new_ws)
                            or (depth == 2 and name in new_lh),
                        },
                    )
                    if path[0] in ("No place yet", "Manual setup"):
                        node["i"] = "later" if path[0] == "No place yet" else "guided"
                    bump(node, row)
                    level = node["kids"]
            special = {"No place yet": 1, "Manual setup": 2}
            ordered = sorted(
                nodes.values(),
                key=lambda n: (special.get(n["id"], 0), -n["count"], n["n"]),
            )
        else:
            for node_id, label, icon, _ in CONCEPT_NODES:
                nodes[node_id] = {
                    "id": node_id,
                    "n": label,
                    "count": 0,
                    "needs": 0,
                    "i": icon,
                    "items": 0,
                }
            for row in self.rows or []:
                node = concept_node_of(row.get("kind"))
                if node:
                    bump(nodes[node], row)
            try:
                index = self._glance_index()
            except Exception:
                index = None
            if index is not None:
                nodes["governance_domain"]["items"] = sum(
                    1
                    for o in index.by_key.values()
                    if o.get("object_type") == "governance_domain"
                )
                for spec in glance.COMING_LATER:
                    if spec["kind"] in nodes:
                        nodes[spec["kind"]]["items"] = len(
                            index.concept_objects(spec["kind"])
                        )
            ordered = [n for n in nodes.values() if n["count"] or n.get("items")] + [
                {
                    "id": "kept",
                    "n": "Kept for later",
                    "count": 0,
                    "needs": 0,
                    "i": "later",
                    "items": sum(
                        nodes[k].get("items", 0)
                        for k in CONCEPT_ITEMS
                        if k != "governance_domain"
                    ),
                }
            ]

        def finish(n):
            kids = n.get("kids")
            if isinstance(kids, dict):
                n["kids"] = [
                    finish(k)
                    for k in sorted(kids.values(), key=lambda k: (-k["count"], k["n"]))
                ][:40]
            return n

        tree = {
            "nodes": [finish(n) for n in ordered],
            "total": len(self.rows or []),
            "needs": sum(1 for r in self.rows or [] if outcome(r) == "needs"),
        }
        self._xtree_cache = (key, tree)
        return tree

    def _planned_new(self) -> Tuple[set, set]:
        ws, lh = set(), set()
        try:
            groups = self._dest_groups()
        except Exception:
            groups = []
        for g in groups:
            e = g.get("entry") or {}
            if e.get("workspace_new") and e.get("workspace"):
                ws.add(e["workspace"])
            if e.get("lakehouse_new") and e.get("lakehouse"):
                lh.add(e["lakehouse"])
        return ws, lh

    # -- the node's header card ----------------------------------------------------------
    def _dest_totals(self) -> Dict[str, Any]:
        groups = self._dest_groups()
        for g in groups:
            g["status"] = self._dest_status(g)
        return {
            "sources": len(groups),
            "set": sum(1 for g in groups if g["status"] == "assigned"),
            "unassigned": sum(1 for g in groups if g["status"] == "unassigned"),
            "incomplete": sum(1 for g in groups if g["status"] == "incomplete"),
            "new_workspaces": len(
                {
                    (g["entry"] or {}).get("workspace")
                    for g in groups
                    if g["entry"] and g["entry"]["workspace_new"]
                }
            ),
            "new_lakehouses": sum(
                1 for g in groups if g["entry"] and g["entry"]["lakehouse_new"]
            ),
        }

    def _group_card(self, g: Dict[str, Any], account=None) -> Dict[str, Any]:
        status = self._dest_status(g)
        entry, value = g.get("entry"), g.get("value")
        if account is not None and account.get("entry"):
            entry, value = account["entry"], None
        where = glance.crumb_of_entry(entry, value) if entry else []
        rec = None
        if not entry:
            try:
                rec = self._rec_view(self._recommendation(g))
            except Exception:
                rec = None
        return {
            "type": "source",
            "gid": account["gid"] if account is not None else g["gid"],
            "label": (
                f"{account['name']} ({g['label']})"
                if account is not None
                else g["label"]
            ),
            "name": account["name"] if account is not None else g["label"],
            "family": g["family"],
            "items": account["items"] if account is not None else g["items"],
            "open": account["open"] if account is not None else g["open"],
            "where": where or glance.crumb_of_rec(rec),
            "suggested": bool(not where and rec),
            "set": bool(entry),
            "own": account is not None and bool(account.get("entry")),
            "status": status,
            "accounts": len(g.get("accounts") or []),
            "inherits": account is not None and not account.get("entry"),
        }

    def _explore_card(self, lens: str, node: str) -> Dict[str, Any]:
        tree = self._explore_tree(lens)
        if not node:
            card = {
                "type": "root",
                "lens": lens,
                "changes": tree["total"],
                "needs": tree["needs"],
            }
            if lens == "concept":
                card["changes"] = sum(n["count"] for n in tree["nodes"])
                card["needs"] = sum(n["needs"] for n in tree["nodes"])
            else:
                try:
                    card.update(self._dest_totals())
                except Exception:
                    pass
            return card
        if lens == "source":
            if node in (SRC_GOV, SRC_OTHER):
                n = next((x for x in tree["nodes"] if x["id"] == node), {})
                return {
                    "type": "plain",
                    "label": n.get("n") or node,
                    "changes": n.get("count", 0),
                    "needs": n.get("needs", 0),
                    "text": (
                        "Domains and their settings: they come from Purview "
                        "governance domains, not from a data source."
                        if node == SRC_GOV
                        else "Changes whose Purview source could not be placed in a "
                        "collection."
                    ),
                }
            for g in self._dest_groups():
                if g["gid"] == node:
                    return self._group_card(g)
                for a in g.get("accounts") or []:
                    if a["gid"] == node:
                        return self._group_card(g, a)
            return {"type": "plain", "label": node, "changes": 0, "needs": 0}
        if lens == "destination":
            crumbs: Dict[Any, Any] = {}
            src = self._src_of()
            sources: Dict[str, Dict[str, Any]] = {}
            count = needs = 0
            of = self._change_outcomes()
            for row in self.rows or []:
                text = " \u203a ".join(self._dest_path(row, crumbs))
                if text != node and not text.startswith(node + " \u203a "):
                    continue
                count += 1
                oc = of.get(row["op_id"]) or outcomes.outcome_of_status(
                    row.get("status")
                )
                needs += oc == "needs"
                gid, label, _, _ = src.get(row["op_id"]) or (SRC_OTHER, "", 0, 0)
                s = sources.setdefault(gid, {"gid": gid, "label": label, "n": 0})
                s["n"] += 1
            families = {g["gid"]: g["family"] for g in self._dest_groups()}
            listed = sorted(sources.values(), key=lambda s: -s["n"])
            for s in listed:
                s["family"] = families.get(s["gid"])
            new_ws, new_lh = self._planned_new()
            last = node.split(" \u203a ")[-1]
            return {
                "type": "destination",
                "path": node,
                "name": last,
                "level": node.count(" \u203a "),
                "changes": count,
                "needs": needs,
                "sources": listed[:6],
                "sources_total": len(listed),
                "new": last in new_ws or last in new_lh,
                "nowhere": node == "No place yet",
                "manual": node == "Manual setup",
            }
        n = next((x for x in tree["nodes"] if x["id"] == node), {})
        return {
            "type": "concept",
            "node": node,
            "icon": n.get("i"),
            "label": n.get("n") or node,
            "changes": n.get("count", 0),
            "needs": n.get("needs", 0),
            "items": n.get("items", 0),
            "kept": node not in ("governance_domain", "tags", "labels", "access"),
        }

    def _explore_decorate(self, page: Dict[str, Any], params: Dict[str, Any]) -> None:
        lens = params.get("lens") if params.get("lens") in LENSES else "source"
        node = (
            params.get("src")
            if lens == "source"
            else params.get("dest") if lens == "destination" else params.get("ckind")
        ) or ""
        page["xtree"] = self._explore_tree(lens)
        page["card"] = self._explore_card(lens, node)
        if params.get("mode") == "objects":
            rows = self._explore_rows(params)
            page["changes_total"] = len(rows or [])
            unfiltered = not any(
                params.get(k) for k in _PARAM_KEYS if k not in ("mode", "lens")
            )
            if unfiltered and rows is not None:
                # The root card counts every change; the item list only those on an
                # item. Domains, their roles and tags belong to no item: say so rather
                # than show two totals that disagree (training findings, r4-explore).
                page["changes_elsewhere"] = max(
                    0, len(self.rows or []) - page["changes_total"]
                )

    # -- selections ----------------------------------------------------------------------
    def _explore_rows(self, params: Dict[str, Any]) -> Optional[List[Dict[str, Any]]]:
        """Every change the Explore list matches (an item stands for its changes)."""

        clean = {k: params.get(k) for k in _PARAM_KEYS if params.get(k) is not None}
        clean["_collect"] = True
        self._collected = []
        mode = clean.get("mode")
        if mode == "changes":
            self._change_page(clean)
        elif mode == "concepts":
            ops = []
            for row in self.rows or []:
                node = concept_node_of(row.get("kind"))
                if node == "governance_domain" and clean.get("ckind") in (
                    "",
                    None,
                    "governance_domain",
                ):
                    ops.append(row)
            self._collected = ops
        else:
            index = self._glance_index()
            if index is None:
                return None
            self._object_page(index, clean)
        seen, out = set(), []
        for r in self._collected or []:
            if r["op_id"] not in seen:
                seen.add(r["op_id"])
                out.append(r)
        self._collected = None
        return out

    def explore_selection_rows(
        self, scope: Dict[str, Any]
    ) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
        """The changes an Explore "all matching" selection stands for, or why not."""

        rows = self._explore_rows(dict(scope.get("params") or {}))
        if rows is None:
            return None, "The inventory is not loaded."
        expected = scope.get("count")
        if (
            expected is None
            or len(rows) != int(expected)
            or (scope.get("digest") and scope["digest"] != queues.digest(rows))
        ):
            return None, (
                f"The changes matching the selection changed (now {len(rows):,}), so "
                "nothing was recorded. Check the list and try again."
            )
        return rows, None

    def explore_match(self, data: Dict[str, Any]) -> None:
        """Count and fingerprint the changes matching the Explore list (light): what
        "Select all N matching" stands for."""

        params = dict(getattr(self, "_objects_params", None) or {})
        rows = self._explore_rows(params) or []
        objects = dict(getattr(self.widget, "objects", None) or {})
        objects["match"] = {
            "params": {k: params.get(k) for k in _PARAM_KEYS if k in params},
            "count": len(rows),
            "digest": queues.digest(rows),
            "seq": data.get("xseq"),
        }
        self.widget.objects = objects

    def explore_options(self, data: Dict[str, Any]) -> None:
        """What the selected changes can be decided as (light): the answers they share,
        how many have a recommendation, and their outcomes."""

        rows = self._selection_rows(data)
        objects = dict(getattr(self.widget, "objects", None) or {})
        if rows is None:
            objects["decide"] = {"seq": data.get("xseq"), "error": True}
            self.widget.objects = objects
            return
        from sempy_labs.migration._purview_to_fabric._policy import (
            _derived_recommendation,
        )

        of = self._change_outcomes()
        counts: Dict[str, int] = {}
        for r in rows:
            oc = of.get(r["op_id"]) or outcomes.outcome_of_status(r.get("status"))
            counts[oc] = counts.get(oc, 0) + 1
        objects["decide"] = {
            "seq": data.get("xseq"),
            "count": len(rows),
            "decisions": queues.common_decisions(rows),
            "recommended": sum(
                1
                for r in rows
                if queues.open_decisions(r) and _derived_recommendation(r)
            ),
            "outcomes": counts,
        }
        self.widget.objects = objects
