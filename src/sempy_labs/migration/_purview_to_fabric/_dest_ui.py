"""Destination map for the Decide screen: where each group of shortcuts or mirrored
databases lands in Fabric, the catalog-style picker data, and bulk accepting
recommendations.

The map is recorded as ordinary decisions (``destmap:<group>`` / ``destination_map``),
so it is shared, undoable and re-planned like every other decision. Everything the
browser receives is paged and kept well below the message budget.
"""

from sempy_labs.migration._purview_to_fabric._timings import timed as _timed
import time
from typing import Any, Dict, List, Optional

from sempy_labs.migration._purview_to_fabric import _destinations as destinations
from sempy_labs.migration._purview_to_fabric import _glance as glance
from sempy_labs.migration._purview_to_fabric._glance_ui import GlanceMixin

GROUP_PAGE = 25
PICK_PAGE = 40
ITEM_PAGE = 40
WORKLIST_CAP = 150
# Primary operations that stand for one item landing in Fabric.
_PRIMARY = {
    "shortcut": ("create_shortcut", "reuse_shortcut"),
    "mirror": ("create_mirror", "reuse_mirror"),
}
ITEM_TYPES = (
    "Lakehouse",
    "Warehouse",
    "KQLDatabase",
    "SQLDatabase",
    "MirroredDatabase",
)


def _family_label(fam: str) -> str:
    return "Shortcuts" if fam == "shortcut" else "Mirrored databases"


_CREATES = {"create_workspace": "workspace", "create_lakehouse": "lakehouse"}


def _existing(
    value: Optional[Dict[str, Any]], gid: str, created: set
) -> Optional[Dict[str, Any]]:
    """A destination entry's summary, no longer "new" for a part its create made."""

    if not value:
        return None
    entry = destinations.summarize(value)
    for kind, part in _CREATES.items():
        if (gid, kind) in created:
            entry[f"{part}_new"] = False
    return entry


class DestinationsMixin(GlanceMixin):
    """Mixed into the controller; uses ``self.rows``, ``self._ctx`` and ``self.session``."""

    _dest_cache: Optional[Dict[str, Any]] = None
    _dest_params: Optional[Dict[str, Any]] = None
    _dest_replan_seconds: Optional[float] = None

    # -- reads ---------------------------------------------------------------------------
    def _dest_directory(self, refresh: bool = False) -> Dict[str, Any]:
        """Domains, workspaces and capacities the person can see (cached)."""

        if self._dest_cache is not None and not refresh:
            return self._dest_cache
        fabric = self.session.fabric
        note = None
        try:
            workspaces = fabric.list_workspaces_detailed()
        except Exception:
            workspaces = [
                dict(w, domainId=None, role=None) for w in self.list_workspaces()
            ]
            note = "Workspace roles and domains could not be read."
        try:
            domains = fabric.list_visible_domains()
        except Exception:
            domains = []
        try:
            capacities = fabric.list_capacities()
        except Exception:
            capacities = []
        domain_rows = [
            {
                "id": d.get("id"),
                "name": d.get("displayName") or d.get("name"),
                "parent": d.get("parentDomainId"),
            }
            for d in domains
        ]
        has_domains = any(w.get("domainId") for w in workspaces)
        if not domain_rows and not note:
            note = (
                "Fabric domains are not visible to you, so workspaces are shown as one "
                "list. Domain membership comes from a domain admin or contributor."
            )
        self._dest_cache = {
            "domains": domain_rows,
            "workspaces": workspaces,
            "capacities": capacities,
            "lakehouses": {},
            "note": note,
            "grouped": bool(domain_rows) and has_domains,
        }
        return self._dest_cache

    def _dest_lakehouses(self, workspace_id: str) -> List[Dict[str, Any]]:
        cache = self._dest_directory()["lakehouses"]
        if workspace_id not in cache:
            try:
                cache[workspace_id] = [
                    {"id": x["id"], "name": x["name"]}
                    for x in self.list_lakehouses(workspace_id)
                ]
            except Exception:
                cache[workspace_id] = []
        return cache[workspace_id]

    def _created_parts(self) -> set:
        """(destination group, create kind) of each planned workspace or lakehouse
        whose create already ran: it exists now, so it is no longer shown as new."""

        from sempy_labs.migration._purview_to_fabric import _queues as queues

        return {
            (row.get("destination_group"), row["kind"])
            for row in self.rows or []
            if row.get("kind") in _CREATES and queues.queue_of(row) == "done"
        }

    def _entry_summary(self, gid: str, value: Optional[Dict[str, Any]]):
        """A destination entry's display parts, as the destination rows show them."""

        return _existing(value, gid, self._created_parts())

    def _dest_groups(self) -> List[Dict[str, Any]]:
        """One row per source group: its items and the entry recorded for it."""

        from sempy_labs.migration._purview_to_fabric import _queues as queues

        groups: Dict[str, Dict[str, Any]] = {}
        decisions = self._ctx.decisions if self._ctx is not None else None
        created = self._created_parts()
        for row in self.rows:
            fam = destinations.family(row.get("kind"))
            if not fam or row.get("kind") not in _PRIMARY[fam]:
                continue
            gid = row.get("destination_group") or destinations.group_id(
                fam, row.get("source"), row.get("account")
            )
            parts = gid.split("|")
            gsource = parts[2] if len(parts) > 2 and parts[2] != "*" else ""
            g = groups.get(gid)
            if g is None:
                label = row.get("destination_group_label") or (
                    f"{row.get('source') or 'Other'} \u00b7 {row.get('account') or 'unknown account'}"
                )
                g = groups[gid] = {
                    "gid": gid,
                    "family": fam,
                    "fams": set(),
                    "source": gsource,
                    "account": "",
                    "collection": label.rsplit(" \u00b7 ", 1)[0],
                    "label": label,
                    "kind_label": _family_label(fam),
                    "items": 0,
                    "open": 0,
                    # Items still to do: not applied, waiting (Later) or skipped.
                    "pending": 0,
                    "entry": None,
                    "accounts": {},
                }
            g["fams"].add(fam)
            if row.get("queue") == "hidden":
                continue
            g["items"] += 1
            g["pending"] += queues.queue_of(row) not in ("done", "hidden")
            g.setdefault("_members", []).append(row)
            needs = row.get("status") == "needs_decision"
            if needs:
                g["open"] += 1
                g.setdefault("_keys", set()).add(queues.item_key(row))
            acct = row.get("destination_account")
            if acct:
                a = g["accounts"].setdefault(
                    acct,
                    {
                        "gid": acct,
                        "name": acct.split("|")[2] if acct.count("|") > 1 else acct,
                        "items": 0,
                        "open": 0,
                    },
                )
                a["items"] += 1
                a["open"] += needs
        for gid, g in groups.items():
            fams = g["fams"] = sorted(g["fams"])
            g["family"] = "shortcut" if "shortcut" in fams else "mirror"
            if len(fams) > 1:
                g["kind_label"] = "Shortcuts and mirrored databases"
            value = destinations.entry(decisions, gid) if decisions else None
            g["entry"] = _existing(value, gid, created)
            g["value"] = value
            record = (
                decisions.record(destinations.subject(gid), destinations.ASPECT)
                if value
                else None
            ) or {}
            provenance = record.get("provenance") or {}
            g["decided_by_you"] = bool(
                record
                and not (
                    record.get("virtual")
                    or provenance.get("policy")
                    or provenance.get("rule")
                )
            )
            accounts = sorted(g["accounts"].values(), key=lambda a: -a["items"])
            for a in accounts:
                own = destinations.entry(decisions, a["gid"]) if decisions else None
                a["entry"] = _existing(own, a["gid"], created)
            g["accounts"] = accounts
        return list(groups.values())

    def _dest_noise(self) -> frozenset:
        """Tokens nearly every source group and destination share (a company prefix
        such as 'contoso'); matching ignores them. Computed once per directory."""

        directory = self._dest_directory()
        if directory.get("noise") is None:
            sources = [
                g.get("collection") or g.get("label") for g in self._dest_groups()
            ]
            names = [d.get("name") for d in directory["domains"]] + [
                w.get("name") for w in directory["workspaces"]
            ]
            directory["noise"] = destinations.shared_tokens(sources, names)
        return directory["noise"]

    def _dest_status(self, g: Dict[str, Any]) -> str:
        if g["entry"] is None:
            return "unassigned"
        needs_lakehouse = g["family"] == "shortcut" and not g["entry"]["lakehouse"]
        return "incomplete" if needs_lakehouse else "assigned"

    def _recommendation(self, g: Dict[str, Any]) -> Dict[str, Any]:
        hints = [h for h in (g.get("collection"), g.get("source")) if h]
        slug = str(g.get("gid") or "").split("|")[1:2]
        if slug and slug[0].startswith("@") and slug[0][1:] not in ("-", ""):
            hints.append(slug[0][1:])
        directory = self._dest_directory()
        ignore = self._dest_noise()
        rec = destinations.recommend(
            hints, directory["domains"], directory["workspaces"], ignore=ignore
        )
        self._apply_template(g, hints, rec, directory)
        if g["family"] == "shortcut" and rec.get("workspace"):
            lakehouses = self._dest_lakehouses(rec["workspace"]["id"])
            wanted = self._template().lakehouse(
                hints[0] if hints else (g.get("label") or "")
            )
            named = next(
                (
                    lh
                    for lh in lakehouses
                    if str(lh.get("name") or "").casefold() == wanted.casefold()
                ),
                None,
            )
            rec["lakehouse"] = (
                {
                    "id": named.get("id"),
                    "name": named.get("name"),
                    "score": 1.0,
                    "confidence": destinations.HIGH,
                    "reason": f"Template: the lakehouse is named '{wanted}' (it exists)",
                }
                if named is not None
                else next(
                    iter(destinations.best_matches(hints, lakehouses, 1, ignore)), None
                )
            )
            if rec["lakehouse"] is None and len(lakehouses) == 1:
                only = lakehouses[0]
                rec["lakehouse"] = {
                    "id": only.get("id"),
                    "name": only.get("name"),
                    "confidence": "medium",
                    "reason": f"The only lakehouse in '{rec['workspace']['name']}'",
                }
        self._plan_new_parts(g, hints, rec, directory)
        rec["alternatives"] = self._dest_alternatives(hints, rec, directory, ignore)
        rec["confidence"] = destinations.overall(rec)
        if g["family"] == "mirror" and rec.get("workspace"):
            rec["confidence"] = rec["workspace"]["confidence"]
        return rec

    @staticmethod
    def _dest_alternatives(hints, rec, directory, ignore) -> List[Dict[str, Any]]:
        """The next two workspaces by name (else others in the recommended domain), with
        their domain, offered as answers beside the recommendation (never applied on
        their own)."""

        chosen = (rec.get("workspace") or {}).get("id")
        domains = {d.get("id"): d for d in directory["domains"]}
        spaces = {w.get("id"): w for w in directory["workspaces"]}
        candidates = list(
            destinations.best_matches(hints, directory["workspaces"], 4, ignore)
        )
        dom_id = (rec.get("domain") or {}).get("id")
        dom_name = (rec.get("domain") or {}).get("name")
        if dom_id:
            named = {m["id"] for m in candidates}
            candidates += [
                {
                    "id": w.get("id"),
                    "name": w.get("name"),
                    "confidence": destinations.LOW,
                    "reason": f"Another workspace in the '{dom_name}' domain",
                }
                for w in directory["workspaces"]
                if w.get("domainId") == dom_id and w.get("id") not in named
            ]
        out = []
        for m in candidates:
            if m["id"] == chosen or not m["id"]:
                continue
            dom = domains.get((spaces.get(m["id"]) or {}).get("domainId"))
            out.append(
                {
                    "id": m["id"],
                    "name": m["name"],
                    "confidence": m["confidence"],
                    "reason": m["reason"],
                    "domain": (
                        {"id": dom.get("id"), "name": dom.get("name")} if dom else None
                    ),
                }
            )
        return out[:2]

    def _template(self):
        from sempy_labs.migration._purview_to_fabric._template import Template

        ctx = getattr(self, "_ctx", None)
        return Template.of(ctx.decisions) if ctx is not None else Template()

    def _apply_template(self, g, hints, rec, directory) -> None:
        """Derive the workspace from the target architecture (AC-86.3, AC-87.1): the
        domain's functional workspace (a stage workspace for Dev and Test collections),
        an existing one first; name matching remains the fallback when no domain is
        known. Each recommendation states the template rule that produced it."""

        template = self._template()
        domain = rec.get("domain")
        collection = hints[0] if hints else (g.get("label") or "")
        if not domain or domain.get("confidence") == destinations.LOW:
            if rec.get("workspace"):
                rec["workspace"]["reason"] = (
                    "No template rule applies (no domain matches); by name: "
                    + rec["workspace"]["reason"]
                )
            rec["rule"] = "name matching (no template rule)"
            return
        stage = template.stage_of(collection)
        wanted = template.functional_workspace(domain["name"], stage)
        existing = next(
            (
                w
                for w in directory["workspaces"]
                if str(w.get("name") or "").casefold() == wanted.casefold()
            ),
            None,
        )
        rule = (
            f"Template: Dev and Test collections land in the stage workspace '{wanted}'"
            if stage
            else f"Template: data lands in the functional workspace of the domain "
            f"'{domain['name']}'"
        )
        rec["rule"] = rule
        current = rec.get("workspace")
        if existing is not None:
            rec["workspace"] = {
                "id": existing["id"],
                "name": existing["name"],
                "score": 1.0,
                "confidence": destinations.HIGH,
                "reason": f"{rule} ('{existing['name']}' exists)",
            }
            if not destinations.writable(existing):
                rec["workspace"]["view_only"] = True
                rec["workspace"]["reason"] += f"; {destinations.VIEW_ONLY_NOTE.lower()}"
        elif current and not stage and current.get("confidence") != destinations.LOW:
            # An existing workspace of the domain that matches by name is its
            # functional workspace.
            current["reason"] = f"{rule}: {current['reason']}"
        else:
            rec["workspace"] = None
            rec["_new_name"] = wanted
            rec["_new_reason"] = rule

    def _plan_new_parts(
        self,
        g: Dict[str, Any],
        hints: List[str],
        rec: Dict[str, Any],
        directory: Dict[str, Any],
    ) -> None:
        """Fill what Fabric lacks with a planned create, so there is a starting point.

        A recommended workspace without a suitable lakehouse gets a planned new one
        (never above Medium); a source nothing resembles gets a planned new workspace
        named for its collection on the first capacity the person can assign (Medium
        when a matching domain is known, otherwise Low). Nothing is created until the
        plan is approved."""

        collection = hints[0] if hints else (g.get("label") or "landing")
        new_name = rec.pop("_new_name", None)
        new_reason = rec.pop("_new_reason", None)
        if rec.get("workspace") is None:
            capacity = next((c for c in directory["capacities"] if c.get("id")), None)
            if capacity is None:
                return
            domain = rec.get("domain")
            conf = destinations.MEDIUM if domain else destinations.LOW
            cap_name = capacity.get("displayName") or capacity["id"]
            new = {
                "name": new_name or collection,
                "capacity_id": capacity["id"],
                "capacity_name": capacity.get("displayName") or "",
            }
            reason = (
                f"{new_reason}: plan it on '{cap_name}'"
                if new_reason
                else f"Nothing in Fabric resembles it; plan a new workspace on '{cap_name}'"
            )
            if domain:
                new["domain_id"] = domain["id"]
                new["domain_name"] = domain["name"]
                reason += f" in the domain '{domain['name']}'"
            rec["workspace"] = {
                "id": None,
                "name": new["name"],
                "new": new,
                "confidence": conf,
                "reason": reason,
            }
        if g["family"] == "shortcut" and rec.get("lakehouse") is None:
            ws = rec["workspace"]
            name = self._template().lakehouse(collection)
            rec["lakehouse"] = {
                "id": None,
                "name": name,
                "new": {"name": name},
                "confidence": destinations.cap_confidence(
                    ws["confidence"], destinations.MEDIUM
                ),
                "reason": (
                    f"No lakehouse in '{ws['name']}' resembles it; plan a new one, "
                    f"named by the template '{name}'"
                    if ws.get("id")
                    else f"A new workspace starts with a new lakehouse, named by the "
                    f"template '{name}'"
                ),
            }

    @_timed("publish.worklist")
    def _worklist(self) -> Dict[str, Any]:
        """The finite list of decisions left, for the Worklist view.

        A decision is one question about one source: the shared question of a group of
        open operations (for example "choose the connection" for one storage account),
        where one Purview source group lands in Fabric, or whether to keep a governance
        concept Fabric cannot receive yet for later. Each row says what the Purview
        object becomes in Fabric and where (``from``, ``to``, ``where``), with a few of
        its items and the curation that travels with them.

        Rows are ordered by confidence tier (High, Medium, Low, then guided work), then
        by impact. Progress counts items, not decisions, and is recomputed from the
        current rows each time."""

        from sempy_labs.migration._purview_to_fabric import _glance as glance
        from sempy_labs.migration._purview_to_fabric import _queues as queues

        units = queues.worklist(self.rows)
        prog = queues.progress(self.rows)
        groups = self._dest_groups() if self.session is not None else []
        try:
            index = self._glance_index()
        except Exception:
            index = None
        by_gid = {}
        for g in groups:
            g["status"] = self._dest_status(g)
            by_gid[g["gid"]] = g
        # A group whose items all ran, wait (Later) or are skipped changes nothing
        # wherever it lands, so where it lands is not an open decision (live runs 1221:
        # "0 changes", and a destination left open on a mirror that was applied).
        groups = [g for g in groups if g["pending"]]
        open_dest = {g["gid"] for g in groups if g["status"] != "assigned"}
        policy_value = getattr(self.session, "policy_value", None)
        if callable(policy_value) and policy_value() is not None:
            # With a policy, the Worklist lists decisions only (FR-94): guided tasks,
            # work that waits, and cards whose only question is where their group lands
            # (its own card) are not decisions.
            units = [u for u in units if not _not_a_decision(u["_members"], open_dest)]
        rows: List[Dict[str, Any]] = []
        members: Dict[str, List[Dict[str, Any]]] = {}
        keysets = []
        for g in groups:
            if g["status"] == "assigned":
                continue
            try:
                rec = self._rec_view(self._recommendation(g))
            except Exception:
                rec = None
            row = {
                "id": f"dest.{g['gid']}",
                "type": "dest",
                "stage": "Where it goes",
                "label": g["label"],
                "gid": g["gid"],
                "family": g["family"],
                "kind_label": g["kind_label"],
                "count": g["open"] or g["items"],
                "status": g["status"],
                "rec": rec,
                "entry": g["entry"],
                "accounts": [
                    {"name": a["name"], "items": a["items"]} for a in g["accounts"][:8]
                ],
                "accounts_total": len(g["accounts"]),
                # AC-87.3: why these items are one group, and how to regroup.
                "grouping": "Grouped by collection: Purview collections decide who "
                "sees this metadata (metadata visibility); scan owners are not read. "
                "Give an account its own place with Override.",
            }
            self._describe_dest_row(row, g, index)
            members[row["id"]] = g.get("_members") or []
            rows.append(row)
            keysets.append((row["count"], g.get("_keys") or set()))
        if callable(policy_value) and policy_value() is not None:
            units = self._group_connections(units, rows, members, keysets)
        for u in units:
            unit_members = u.pop("_members", [])
            g = by_gid.get(u.get("destination_group") or "")
            row = dict(
                u,
                type="group",
                lands=(
                    {
                        "gid": g["gid"],
                        "label": g["label"],
                        "family": g["family"],
                        "entry": g["entry"],
                        "status": g["status"],
                    }
                    if g
                    else None
                ),
            )
            self._describe_group_row(row, unit_members, index)
            members[row["id"]] = unit_members
            keysets.append((row["count"], set(row.pop("item_keys", None) or [])))
            rows.append(row)
        rows.extend(self._defer_rows(index))
        curation = self._curation_rows(index, by_gid, members)
        if callable(policy_value) and policy_value() is not None:
            # The policy answers it (its rule on uncurated work, on or off).
            curation["rows"] = [r for r in curation["rows"] if r.get("done")]
        rows.extend(curation["rows"])
        glance.order_rows(rows)
        # The target architecture comes first, above the decisions it drives.
        template_row = self._template_row(rows, groups)
        asks = self._wl_asks(rows, members)
        self._attach_items(rows[:WORKLIST_CAP], members)
        keys = set().union(*(k for _, k in keysets)) if keysets else set()
        covered = len(keys)
        top = set().union(
            *(k for _, k in sorted(keysets, key=lambda x: -x[0])[:25]), set()
        )
        # Questions are open decisions only: what can wait (a concept Fabric cannot
        # receive yet, uncurated work) is Later, and guided work is Manual.
        open_rows = [r for r in rows if not r.get("done") and r["type"] != "review"]
        questions = [
            r
            for r in open_rows
            if r["type"] not in ("defer", "curate") and not r.get("guided")
        ]
        # Questions can share changes (a connection question and a landing question
        # about the same storage account): count each change once.
        waiting = {
            m.get("op_id")
            for r in questions
            for m in members.get(r["id"]) or []
            if m.get("op_id")
        }
        stages: Dict[str, int] = {}
        tiers: Dict[str, int] = {}
        for r in open_rows:
            stages[r["stage"]] = stages.get(r["stage"], 0) + 1
            tiers[r["tier"]] = tiers.get(r["tier"], 0) + 1
        return {
            "left": len(questions),
            "changes": len(waiting),
            "covered": covered,
            "top25": round(100 * len(top) / covered) if covered else 0,
            "items": prog["items"],
            "items_open": prog["open"],
            "items_resolved": prog["resolved"],
            "stages": [[s, stages[s]] for s in stages],
            "tiers": [
                [t, name, note, tiers.get(t, 0)] for t, name, note in glance.TIERS
            ],
            # The largest open decision, when tier order puts it out of first view.
            "biggest": glance.biggest(rows, covered),
            "rows": rows[:WORKLIST_CAP],
            "rows_total": len(rows),
            "asks": asks,
            "curation": curation["summary"],
            "template": template_row,
        }

    def _group_connections(
        self,
        units: List[Dict[str, Any]],
        rows: List[Dict[str, Any]],
        members: Dict[str, List[Dict[str, Any]]],
        keysets: List[Any],
    ) -> List[Dict[str, Any]]:
        """With a policy, every source account whose decision is the Fabric connection
        is one decision: the connections card, a table of accounts with a connection
        per row (FR-94). Returns the other units."""

        from sempy_labs.migration._purview_to_fabric import _queues as queues

        conns = [
            u
            for u in units
            if str(u.get("reason") or "").startswith(queues.CONNECTION_REASON)
        ]
        if not conns:
            return units
        accounts = []
        all_members: List[Dict[str, Any]] = []
        for u in sorted(conns, key=lambda x: (-x["count"], x["label"])):
            unit_members = u.pop("_members", [])
            all_members.extend(unit_members)
            label = str(u.get("label") or "")
            source, _, account = label.rpartition(" \u00b7 ")
            accounts.append(
                {
                    "id": u["id"],
                    "group": u["group"],
                    "sub": u["sub"],
                    "label": label,
                    "source": source or label,
                    "account": account,
                    "kind": u.get("kind"),
                    "count": u["count"],
                    "ops": u["ops"],
                    "digest": u["digest"],
                }
            )
        n = len(accounts)
        items = sum(a["count"] for a in accounts)
        row = {
            "id": "conns",
            "type": "conns",
            "tier": "medium",
            "conf": "medium",
            "stage": "Connections",
            "label": f"{n:,} account{'' if n == 1 else 's'} with no matching connection",
            "title": (
                f"{n:,} source account{'' if n == 1 else 's'} have no matching "
                "Fabric connection"
                if n != 1
                else "1 source account has no matching Fabric connection"
            ),
            "count": items,
            "ops": sum(a["ops"] for a in accounts),
            "accounts": accounts[:500],
            "accounts_total": n,
            "from": {
                "i": "storage",
                "type": "Purview sources",
                "name": f"{n:,} accounts",
            },
            "to": {
                "i": "connection",
                "type": "Fabric connections",
                "name": "Connections",
            },
            "where_is": "none",
            "why": "No Fabric connection you can use names these accounts in its "
            "endpoint. Choose one per account, keep them for later, or make manual tasks to "
            "create them, or create one here; source credentials are never reused and "
            "nothing is created until you choose Create.",
        }
        members[row["id"]] = all_members
        keysets.append((items, {queues.item_key(r) for r in all_members}))
        rows.append(row)
        return [u for u in units if u not in conns]

    _template_offset = 0
    # Unsaved rule edits being previewed (AC-86.4); never recorded until Save.
    _template_draft: Optional[Dict[str, Any]] = None

    def _template_row(
        self, rows: List[Dict[str, Any]], groups: List[Dict[str, Any]]
    ) -> Optional[Dict[str, Any]]:
        """The target architecture, first in the Worklist: its fields (defaults
        marked) and the tree it produces, bounded and paged (AC-86.1, AC-86.4).

        With unsaved edits, the tree shows what they would produce: planned creates
        take the edited names, and an existing (or decided) workspace or lakehouse is
        kept and shown with the name the rule gives."""

        from sempy_labs.migration._purview_to_fabric import _template as template

        if self._ctx is None:
            return None
        current = template.Template.of(self._ctx.decisions)
        draft = self._template_draft
        effective = (
            template.Template(
                {k: v for k, v in draft.items() if template.DEFAULTS.get(k) != v}
            )
            if draft is not None
            else current
        )
        recorded = self._ctx.decisions.record(template.SUBJECT, template.ASPECT)
        domains = template.domain_entries(list(self._ctx.ops.values()), effective)
        recs = {r["gid"]: r.get("rec") for r in rows if r.get("type") == "dest"}
        tree_groups = []
        for g in groups:
            collection = g.get("collection") or g.get("source") or g["label"]
            stage = effective.stage_of(collection)
            value = g.get("entry")
            if value:
                item = {
                    "label": g["label"],
                    "domain": value.get("domain"),
                    "workspace": value.get("workspace"),
                    "workspace_new": value.get("workspace_new"),
                    "lakehouse": value.get("lakehouse"),
                    "lakehouse_new": value.get("lakehouse_new"),
                    "decided": True,
                }
                templated = bool(item["domain"])
            else:
                rec = recs.get(g["gid"]) or {}
                ws, lh = rec.get("workspace") or {}, rec.get("lakehouse") or {}
                dom = rec.get("domain") or {}
                item = {
                    "label": g["label"],
                    "domain": dom.get("name"),
                    "workspace": ws.get("name"),
                    "workspace_new": ws.get("new"),
                    "lakehouse": lh.get("name"),
                    "lakehouse_new": lh.get("new"),
                }
                templated = bool(dom.get("name")) and dom.get("confidence") != (
                    destinations.LOW
                )
            rule_ws = (
                effective.functional_workspace(item["domain"], stage)
                if templated
                else None
            )
            rule_lh = (
                effective.lakehouse(collection) if g["family"] == "shortcut" else None
            )
            if not item.get("decided"):
                # A planned create takes the name the (edited) rule gives.
                if rule_ws and item["workspace_new"]:
                    item["workspace"] = rule_ws
                if rule_lh and item["lakehouse_new"]:
                    item["lakehouse"] = rule_lh
            item.update(rule_workspace=rule_ws, rule_lakehouse=rule_lh, stage=stage)
            tree_groups.append(item)
        view = effective.view()
        from sempy_labs.migration._purview_to_fabric import _policy

        profile = _policy.Policy(self.session.policy_value()).profile or {}
        defaults = dict(template.DEFAULTS, **(profile.get("structure") or {}))
        for field in view["fields"]:
            field["default"] = defaults[field["key"]]
        if draft is not None:
            view["edited_by"] = current.provenance.get("actor")
        return {
            "id": "template",
            "type": "template",
            "tier": "high",
            "conf": None,
            "stage": "Target architecture",
            "label": "Target architecture",
            "title": "Target architecture: how Purview lands in Fabric",
            "count": 0,
            "done": recorded is not None,
            "draft": draft is not None,
            "template": view,
            "saved": current.values if draft is not None else None,
            "preview": template.preview(
                effective, domains, tree_groups, offset=self._template_offset
            ),
            "from": {
                "i": "purview_domain",
                "type": "Purview estate",
                "name": f"{len(domains):,} governance domains, {len(groups):,} source groups",
                "sub": "",
            },
            "to": {
                "i": "fabric_domain",
                "type": "Fabric",
                "name": "Domains, workspaces, lakehouses",
                "sub": "recommendations only; nothing is applied",
                "tone": "fab",
            },
            "where": [],
        }

    def template_set(self, data: Dict[str, Any]) -> None:
        """Record the target architecture (a person's decision; AC-86.1, AC-86.5):
        recommendations are recomputed and none is applied."""

        from sempy_labs.migration._purview_to_fabric import _template as template

        value = data.get("value") or {}
        if data.get("reset"):
            value = {}
        problem = template.validate(value)
        if problem:
            self._status(
                f"The target architecture was not recorded: {problem}", "error"
            )
            return
        # Only what differs from the defaults is recorded as an edit.
        edits = {k: v for k, v in value.items() if template.DEFAULTS.get(k) != v}
        self._template_draft = None
        plan = self.session.decide(template.SUBJECT, template.ASPECT, edits)
        self._publish_plan(plan)
        self._status(
            "Target architecture recorded. Recommendations were recomputed; none is "
            "applied until you accept it.",
            "success",
        )

    def template_preview(self, data: Dict[str, Any]) -> None:
        """Show the tree that unsaved rule edits would produce (AC-86.4). Nothing is
        recorded and no recommendation changes until the rules are saved."""

        from sempy_labs.migration._purview_to_fabric import _template as template

        if data.get("clear"):
            self._template_draft = None
            self._publish_view("groups")
            return
        value = {} if data.get("reset") else dict(data.get("value") or {})
        problem = template.validate(value)
        if problem:
            self._status(f"The preview was not updated: {problem}", "error")
            return
        self._template_draft = dict(template.DEFAULTS, **value)
        self._publish_view("groups")

    def template_page(self, data: Dict[str, Any]) -> None:
        self._template_offset = max(0, int(data.get("offset") or 0))
        self._publish_view("groups")

    def _curation_rows(
        self,
        index: Optional[Any],
        by_gid: Dict[str, Dict[str, Any]],
        members: Dict[str, List[Dict[str, Any]]],
    ) -> Dict[str, Any]:
        """One High-confidence Defer per source group for the landing work whose assets
        nobody owns, curates or uses (FR-89), with how much it shrinks the plan."""

        from sempy_labs.migration._purview_to_fabric import _curation as curation
        from sempy_labs.migration._purview_to_fabric import _queues as queues

        empty = {"rows": [], "summary": None}
        if index is None or self.session is None or self.session.state is None:
            return empty
        state = self.session.state
        snapshot = state.latest_snapshot()
        if snapshot is None:
            return empty
        unverified = curation.unverified_signals(
            state.records("extractions", snapshot_id=snapshot["snapshot_id"])
        )
        landing = [r for r in self.rows if r.get("kind") in curation.LANDING_KINDS]
        verdicts = curation.classify(landing, index, unverified, self._op_sources)
        by_group: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}
        for verdict in ("uncurated", "unverified"):
            for row in verdicts[verdict]:
                gid = row.get("destination_group") or "other"
                by_group.setdefault(gid, {"uncurated": [], "unverified": []})[
                    verdict
                ].append(row)
        rows = []
        total_open = 0
        for gid, found in sorted(by_group.items()):
            mine = found["uncurated"]
            if not mine:
                continue
            open_rows = [r for r in mine if r["queue"] != "hidden"]
            deferred = [r for r in mine if curation.is_curation_deferral(r)]
            if not open_rows and not deferred:
                continue
            g = by_gid.get(gid) or {}
            label = g.get("label") or "Other sources"
            items = len({queues.item_key(r) for r in mine})
            total_open += len(open_rows)
            row = {
                "id": f"curate.{gid}",
                "type": "curate",
                "tier": "high",
                "conf": "high",
                "stage": "Scope",
                "gid": gid,
                "label": label,
                "title": f"{label}: keep what nobody curates for later",
                "count": items,
                "ops": len(open_rows),
                "digest": queues.digest(open_rows),
                "done": not open_rows,
                "deferred": len(deferred),
                "unverified": len(found["unverified"]),
                "signals": [[s, curation.SIGNAL_TEXT[s]] for s, _ in curation.SIGNALS],
                "from": {
                    "i": glance.source_icon(g.get("label")),
                    "type": "Purview assets",
                    "name": label,
                    "sub": f"{items:,} asset{'' if items == 1 else 's'} with no curation",
                },
                "to": {
                    "i": "later",
                    "type": "Later",
                    "name": "Not migrated now",
                    "sub": "Comes back when its source changes, or with Undo",
                    "tone": "later",
                },
                "where": [],
                "why": (
                    "All six signals were checked on each asset, its Unified Catalog "
                    "twin and its columns, and none was found: "
                    + ", ".join(curation.SIGNAL_TEXT[s] for s, _ in curation.SIGNALS)
                    + ". Usage means part of a data product: lineage and query "
                    "activity are not read. A signal that could not be verified is "
                    "not counted as absent."
                ),
            }
            members[row["id"]] = open_rows or deferred
            rows.append(row)
        landing_open = [r for r in landing if r["queue"] != "hidden"]
        summary = {
            "ops": total_open,
            "of": len(landing_open),
            "share": (
                round(100 * total_open / len(landing_open)) if landing_open else 0
            ),
            "unverified": len(verdicts["unverified"]),
        }
        return {"rows": rows, "summary": summary}

    def _op_sources(self, row: Dict[str, Any]) -> List[str]:
        ops = getattr(self._ctx, "ops", None) or {}
        return list((ops.get(row["op_id"]) or {}).get("source_keys") or [])

    def _curation_ops(self, gid: str, deferred: bool = False) -> List[Dict[str, Any]]:
        """The open (or, with ``deferred``, the curation-deferred) landing work of one
        source group whose assets nobody curates."""

        from sempy_labs.migration._purview_to_fabric import _curation as curation

        index = self._glance_index()
        state = self.session.state
        snapshot = state.latest_snapshot()
        unverified = curation.unverified_signals(
            state.records("extractions", snapshot_id=snapshot["snapshot_id"])
        )
        rows = [
            r
            for r in curation.classify(self.rows, index, unverified, self._op_sources)[
                "uncurated"
            ]
            if (r.get("destination_group") or "other") == gid
        ]
        if deferred:
            return [r for r in rows if curation.is_curation_deferral(r)]
        return [r for r in rows if r["queue"] != "hidden"]

    def curation_defer(self, data: Dict[str, Any]) -> None:
        """Accept a curation Defer: the shown operations get the review status deferred
        (AC-89.3); refused when they changed since shown, or above 500 unconfirmed."""

        from sempy_labs.migration._purview_to_fabric import _curation as curation
        from sempy_labs.migration._purview_to_fabric import _queues as queues

        gid = str(data.get("gid") or "")
        rows = self._curation_ops(gid)
        if not rows or queues.digest(rows) != data.get("digest"):
            self._publish_plan()
            self._status(
                "These assets changed since they were shown, so nothing moved to Later. "
                "Check the card again.",
                "error",
            )
            return
        if len(rows) > 500 and not data.get("confirm"):
            self._status(f"Confirm deferring {len(rows):,} changes first.", "error")
            return
        self.bulk(
            {
                "op": "defer",
                "selection": {"op_ids": [r["op_id"] for r in rows]},
                "reason": curation.REASON,
                "undo_key": data.get("undo_key"),
            }
        )

    def curation_undo(self, data: Dict[str, Any]) -> None:
        rows = self._curation_ops(str(data.get("gid") or ""), deferred=True)
        if not rows:
            self._status("Nothing in Later here to bring back.", "error")
            return
        self.bulk({"op": "reopen", "selection": {"op_ids": [r["op_id"] for r in rows]}})

    @_timed("publish.destinations")
    def _publish_destinations(self) -> None:
        """Publish totals and one page of the destination map."""

        if self.session is None or not self.rows:
            return
        params = self._dest_params = self._dest_params or {
            "offset": 0,
            "query": "",
            "status": "",
        }
        groups = self._dest_groups()
        for g in groups:
            g["status"] = self._dest_status(g)
        totals = {
            "groups": len(groups),
            "items": sum(g["items"] for g in groups),
            "assigned": sum(1 for g in groups if g["status"] == "assigned"),
            "unassigned": sum(1 for g in groups if g["status"] == "unassigned"),
            "incomplete": sum(1 for g in groups if g["status"] == "incomplete"),
            "items_assigned": sum(
                g["items"] for g in groups if g["status"] == "assigned"
            ),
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
        query = str(params.get("query") or "").strip().casefold()
        status = params.get("status") or ""
        shown = [
            g
            for g in groups
            if (not status or g["status"] == status)
            and (not query or query in g["label"].casefold())
        ]
        shown.sort(key=lambda g: (-g["items"], g["label"]))
        size = GROUP_PAGE
        offset = max(0, min(int(params.get("offset") or 0), max(0, len(shown) - 1)))
        offset -= offset % size
        params["offset"] = offset
        page = shown[offset:][:size]
        rows = []
        for g in page:
            row = {
                k: g[k]
                for k in (
                    "gid",
                    "family",
                    "label",
                    "kind_label",
                    "items",
                    "open",
                    "entry",
                    "status",
                    "accounts",
                    "decided_by_you",
                )
            }
            row["accounts_total"] = len(g["accounts"])
            row["accounts"] = g["accounts"][:12]
            if g["status"] != "assigned" and params.get("active"):
                try:
                    rec = self._recommendation(g)
                except Exception:
                    rec = {}
                row["recommendation"] = self._rec_view(rec)
            # Domain > Workspace > Lakehouse: the recorded destination, else the suggestion.
            row["where"] = glance.crumb_of_entry(
                g["entry"], g.get("value")
            ) or glance.crumb_of_rec(row.get("recommendation"))
            row["domain"] = next(
                (part["n"] for part in row["where"] if part["k"] == "domain"), ""
            )
            mirrors = sum(
                1 for m in g.get("_members") or [] if "mirror" in str(m.get("kind"))
            )
            shortcuts = len(g.get("_members") or []) - mirrors
            row["becomes"] = ", ".join(
                f"{n:,} {word}{'' if n == 1 else 's'}"
                for n, word in ((shortcuts, "shortcut"), (mirrors, "mirrored database"))
                if n
            )
            rows.append(row)
        directory = self._dest_directory() if params.get("active") else {"note": None}
        self.widget.dest_view = {
            "totals": totals,
            "rows": rows,
            "rows_total": len(shown),
            "offset": offset,
            "page": size,
            "params": {
                k: v for k, v in params.items() if k not in ("offset", "active")
            },
            "note": directory["note"],
            "replan_seconds": self._dest_replan_seconds,
            "preview": getattr(self, "_dest_preview", None),
        }

    @staticmethod
    def _rec_view(rec: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if not rec or not (rec.get("workspace") or rec.get("domain")):
            return None
        pick = lambda x: (  # noqa: E731
            dict(
                {k: x.get(k) for k in ("id", "name", "confidence", "reason")},
                new=bool(x.get("new")),
                view_only=bool(x.get("view_only")),
            )
            if x
            else None
        )

        def part(x):
            if not x:
                return None
            if x.get("new"):
                return {"new": x["new"]}
            return {"id": x["id"], "name": x["name"]}

        value = {
            "workspace": part(rec.get("workspace")),
            "lakehouse": part(rec.get("lakehouse")),
            "domain": part(rec.get("domain")),
        }
        return {
            "domain": pick(rec.get("domain")),
            "workspace": pick(rec.get("workspace")),
            "lakehouse": pick(rec.get("lakehouse")),
            "value": value,
            "confidence": rec.get("confidence"),
            "bulk": destinations.may_bulk_accept(rec.get("confidence")),
            "alternatives": list(rec.get("alternatives") or []),
        }

    # -- the picker ----------------------------------------------------------------------
    def dest_view(self, data: Dict[str, Any]) -> None:
        params = self._dest_params = self._dest_params or {
            "offset": 0,
            "query": "",
            "status": "",
        }
        for key in ("offset", "query", "status"):
            if key in data:
                params[key] = data[key]
        params["active"] = True
        self._publish_destinations()

    def _pick_context(self, gid: str) -> Dict[str, Any]:
        """The picker's starting point for one source group: its recommendation, its
        current destination and the selection to show first (current, else the
        recommendation's existing workspace and lakehouse)."""

        g = next((x for x in self._dest_groups() if x["gid"] == gid), None)
        if g is None:
            return {}
        try:
            rec = self._rec_view(self._recommendation(g))
        except Exception:
            rec = None
        value = g.get("value") or {}
        start = value or (rec or {}).get("value") or {}
        ws = start.get("workspace") or {}
        lh = start.get("lakehouse") or {}
        selected = None
        if ws.get("id"):
            directory = self._dest_directory()
            known = next(
                (w for w in directory["workspaces"] if w.get("id") == ws["id"]), {}
            )
            selected = {
                "from": "current" if value else "recommended",
                "domain": known.get("domainId") if directory["grouped"] else None,
                "workspace": {
                    "id": ws["id"],
                    "name": ws.get("name") or known.get("name"),
                },
                "item": (
                    {"id": lh["id"], "name": lh.get("name")} if lh.get("id") else None
                ),
            }
        return {
            "gid": gid,
            "label": g["label"],
            "family": g["family"],
            "items_count": g["open"] or g["items"],
            "rec": rec,
            "where_rec": glance.crumb_of_rec(rec),
            "where_now": glance.crumb_of_entry(g["entry"], value),
            "selected": selected,
        }

    def dest_pick(self, data: Dict[str, Any]) -> None:
        """One page of the picker: domains with counts, workspaces, or a workspace's items.

        Search-first: the person types before any long list is drawn. Without domains
        (not an admin or a domain member) it degrades to one flat workspace list. With
        ``gid`` (the picker opening for a source group) it also sends the group's
        recommendation and current destination, and starts at that selection.
        """

        directory = self._dest_directory(refresh=bool(data.get("refresh")))
        context = self._pick_context(str(data["gid"])) if data.get("gid") else {}
        selected = context.get("selected") if data.get("start") else None
        if selected:
            data = dict(data, workspace_id=selected["workspace"]["id"])
            if selected.get("domain"):
                data["domain_id"] = selected["domain"]
        query = str(data.get("query") or "").strip().casefold()
        domain_id = data.get("domain_id")
        workspaces = directory["workspaces"]
        counts: Dict[Optional[str], int] = {}
        for w in workspaces:
            counts[w.get("domainId")] = counts.get(w.get("domainId"), 0) + 1
        pool = [
            w
            for w in workspaces
            if (domain_id is None or (w.get("domainId") or "") == domain_id)
            and (not query or query in str(w.get("name")).casefold())
        ]
        # Workspaces the person can write to first; View-only ones stay pickable (they
        # decide where data lands; someone with write runs it).
        pool.sort(
            key=lambda w: (
                not destinations.writable(w),
                str(w.get("name")).casefold(),
            )
        )
        offset = max(0, int(data.get("offset") or 0))
        hints = [h for h in (data.get("hint"),) if h]
        recommended = {
            m["id"]: m
            for m in destinations.best_matches(
                hints,
                pool,
                5,
                self._dest_noise() if self.session is not None else (),
            )
        }
        page = pool[offset:][:PICK_PAGE]
        out: Dict[str, Any] = {
            "token": data.get("token"),
            "domains": [
                dict(d, count=counts.get(d["id"], 0)) for d in directory["domains"]
            ][:200],
            "unassigned": counts.get(None, 0),
            "grouped": directory["grouped"],
            "note": directory["note"],
            "capacities": directory["capacities"][:100],
            "workspaces": [
                {
                    "id": w["id"],
                    "name": w["name"],
                    "domainId": w.get("domainId"),
                    "role": w.get("role"),
                    "writable": destinations.writable(w),
                    "recommended": (recommended.get(w["id"]) or {}).get("confidence"),
                    "reason": (recommended.get(w["id"]) or {}).get("reason"),
                }
                for w in page
            ],
            "workspaces_total": len(pool),
            "offset": offset,
            "page": PICK_PAGE,
            "query": data.get("query") or "",
            "domain_id": domain_id,
            "items": None,
            **context,
        }
        workspace_id = data.get("workspace_id")
        if workspace_id:
            out["items"] = self._dest_items(
                str(workspace_id),
                query,
                data.get("types"),
                int(data.get("item_offset") or 0),
            )
        self.widget.dest_pick = out

    def _dest_items(
        self, workspace_id: str, query: str, types: Optional[List[str]], offset: int
    ) -> Dict[str, Any]:
        wanted = [t for t in (types or []) if t in ITEM_TYPES] or ["Lakehouse"]
        fabric = self.session.fabric
        try:
            result = fabric.search_catalog(
                query, types=wanted, workspace_id=workspace_id
            )
            found = result.get("items") or []
            source = result.get("source")
            fallback = bool(result.get("fallback"))
        except Exception:
            found, source, fallback = [], "unavailable", False
        found.sort(key=lambda i: str(i.get("displayName")).casefold())
        return {
            "workspace_id": workspace_id,
            "rows": [
                {
                    "id": i.get("id"),
                    "name": i.get("displayName"),
                    "type": i.get("type"),
                    "description": (i.get("description") or "")[:200],
                }
                for i in found[offset:][:ITEM_PAGE]
            ],
            "total": len(found),
            "offset": offset,
            "page": ITEM_PAGE,
            "source": source,
            "fallback": fallback,
        }

    # -- changing the map ----------------------------------------------------------------
    def dest_set(self, data: Dict[str, Any]) -> None:
        """Record (or clear, with no value) the destination of one source group."""

        session = self._require_session()
        gid = str(data.get("gid") or "")
        if not gid:
            self._status("Choose a source group.", "error")
            return
        value = data.get("value")
        if value is not None:
            problem = destinations.validate(value)
            if problem:
                self._status(problem, "error")
                return
        started = time.perf_counter()
        plan = session.decide(destinations.subject(gid), destinations.ASPECT, value)
        self._dest_replan_seconds = round(time.perf_counter() - started, 1)
        # A destination can move changes across groups and invalidate approvals.
        # Publish that revision once, without retrying unrelated Graph name reads.
        self._publish_plan(plan, destination_edit=True)
        self._status(
            (
                "Destination recorded. Approvals of edited changes no longer apply."
                if value is not None
                else "Destination cleared."
            ),
            "success",
        )

    def _accept_candidates(self, gids: Optional[List[str]]) -> List[Dict[str, Any]]:
        """Groups whose High recommendation could be accepted, with what it covers."""

        found = []
        for g in self._dest_groups():
            if gids is not None and g["gid"] not in gids:
                continue
            if g["entry"] is not None:
                continue
            rec = self._recommendation(g)
            view = self._rec_view(rec)
            if not view or not view["bulk"] or not view["workspace"]:
                continue
            if g["family"] == "shortcut" and not view["lakehouse"]:
                continue
            found.append(dict(g, rec=view))
        return found

    def dest_accept_preview(self, data: Dict[str, Any]) -> None:
        if data.get("cancel"):
            self._dest_preview = None
            self._publish_destinations()
            return
        gids = data.get("gids")
        found = self._accept_candidates(gids if isinstance(gids, list) else None)
        total = sum(g["items"] for g in found)
        self._dest_preview = {
            "gids": [g["gid"] for g in found],
            "groups": len(found),
            "items": total,
            "confirm": destinations.needs_confirmation(total),
            "rows": [
                {
                    "gid": g["gid"],
                    "label": g["label"],
                    "items": g["items"],
                    "workspace": g["rec"]["workspace"]["name"],
                    "lakehouse": (g["rec"]["lakehouse"] or {}).get("name"),
                    "reason": g["rec"]["workspace"]["reason"],
                }
                for g in found[:50]
            ],
        }
        self._publish_destinations()

    def dest_accept(self, data: Dict[str, Any]) -> None:
        """Apply the previewed High recommendations in one plan revision."""

        session = self._require_session()
        preview = getattr(self, "_dest_preview", None) or {}
        gids = [str(x) for x in data.get("gids") or []]
        if not gids or gids != preview.get("gids"):
            self._status(
                "The recommendations changed since you previewed them; preview again.",
                "error",
            )
            return
        if preview.get("confirm") and not data.get("confirm"):
            self._status(
                f"This covers {preview['items']:,} items. Confirm to apply it.",
                "error",
            )
            return
        found = {g["gid"]: g for g in self._accept_candidates(gids)}
        decisions = []
        for gid in gids:
            g = found.get(gid)
            if g is None:
                continue
            rec = g["rec"]
            value = {
                "workspace": {
                    "id": rec["workspace"]["id"],
                    "name": rec["workspace"]["name"],
                },
                "domain": (
                    {"id": rec["domain"]["id"], "name": rec["domain"]["name"]}
                    if rec.get("domain")
                    else None
                ),
                "lakehouse": (
                    {"id": rec["lakehouse"]["id"], "name": rec["lakehouse"]["name"]}
                    if rec.get("lakehouse")
                    else None
                ),
            }
            decisions.append((destinations.subject(gid), destinations.ASPECT, value))
        started = time.perf_counter()
        plan = session.decide_many(decisions, reason="Accepted High recommendations")
        self._publish_plan(plan)
        self._dest_replan_seconds = round(time.perf_counter() - started, 1)
        self._dest_preview = None
        self._publish_destinations()
        self._status(
            f"Recorded {len(decisions)} destinations. Approvals of changes they edited "
            "no longer apply.",
            "success",
        )


class EngineDestinations(DestinationsMixin):
    """The destination recommender without the widget: what the policy accepts when a
    rule settles "the destinations the recommender rates High" (AC-92.17).

    Built from the plan's operations and the person's own decisions (no policy
    layer), so a destination the policy recorded never changes the recommendation it
    came from. Reads the Fabric directory through the session's cached adapter.
    """

    def __init__(self, session: Any, ops: List[Dict[str, Any]], decisions: Any, assets):
        from types import SimpleNamespace

        from sempy_labs.migration._purview_to_fabric._coverage import source_for_type
        from sempy_labs.migration._purview_to_fabric._queues import host_of

        self.session = session
        self.widget = None
        self._ctx = SimpleNamespace(
            decisions=decisions, ops={op["op_id"]: op for op in ops}
        )
        self.list_workspaces = session.fabric.list_workspaces
        self._dest_cache = None
        rows = []
        for op in ops:
            if not op.get("destination_group"):
                continue
            asset = (
                next(
                    (assets[k] for k in op.get("source_keys") or [] if k in assets),
                    None,
                )
                or {}
            )
            qn = asset.get("qualified_name")
            rows.append(
                {
                    "op_id": op["op_id"],
                    "kind": op.get("kind"),
                    "status": op.get("status"),
                    "queue": "",
                    "destination_group": op.get("destination_group"),
                    "destination_group_label": op.get("destination_group_label"),
                    "destination_account": op.get("destination_account"),
                    "source": asset.get("source")
                    or source_for_type(asset.get("source_type"), qn),
                    "account": host_of(qn),
                    "source_qn": qn,
                    "source_label": op.get("source_label"),
                }
            )
        self.rows = rows

    def list_lakehouses(self, workspace_id: str) -> List[Dict[str, Any]]:
        items = self.session.fabric.list_workspace_items(workspace_id) or []
        return [
            {"id": i.get("id"), "name": i.get("displayName") or i.get("name")}
            for i in items
            if str(i.get("type") or "").casefold() == "lakehouse"
        ]

    def recommendations(self) -> Dict[str, Dict[str, Any]]:
        """``{group: {"value", "confidence", "collection", "source", "domain",
        "items"}}`` for every source group without a destination of its own."""

        found: Dict[str, Dict[str, Any]] = {}
        for g in self._dest_groups():
            if g["entry"] is not None:
                continue
            try:
                rec = self._recommendation(g)
            except (
                Exception
            ):  # noqa: BLE001 - an unreadable directory recommends nothing
                continue
            view = self._rec_view(rec) or {}
            value = None
            ws = rec.get("workspace")
            needs_lh = g["family"] == "shortcut"
            if ws and (rec.get("lakehouse") or not needs_lh):
                value = _entry_of(rec)
            domain = (rec.get("domain") or {}).get("name")
            domain_ref = (
                {"id": rec["domain"].get("id"), "name": rec["domain"].get("name")}
                if (rec.get("domain") or {}).get("id")
                else None
            )
            found[g["gid"]] = {
                "value": value,
                "confidence": rec.get("confidence"),
                "bulk": bool(view.get("bulk")),
                "collection": g.get("collection"),
                "source": g.get("source"),
                "domain": domain,
                "domain_ref": domain_ref,
                "items": g.get("items"),
                "reason": (ws or {}).get("reason"),
            }
            # Each source account below the collection, so a rule can place one source
            # family (for example ADLS Gen2) on its own (it overrides the collection).
            for account in g.get("accounts") or []:
                parts = str(account.get("gid") or "").split("|")
                if account.get("entry") is not None or len(parts) < 3:
                    continue
                found[account["gid"]] = {
                    "value": None,
                    "confidence": None,
                    "collection": g.get("collection"),
                    "source": parts[1],
                    "account": parts[2],
                    "domain": domain,
                    "domain_ref": domain_ref,
                    "items": account.get("items"),
                    "parent": g["gid"],
                }
        return found


def _entry_of(rec: Dict[str, Any]) -> Dict[str, Any]:
    """A destination-map value from a recommendation (existing or planned parts)."""

    def part(x):
        if not x:
            return None
        if x.get("new"):
            return {"id": None, "name": x.get("name"), "new": dict(x["new"])}
        return {"id": x.get("id"), "name": x.get("name")}

    return {
        "workspace": part(rec.get("workspace")),
        "domain": (
            {"id": rec["domain"]["id"], "name": rec["domain"]["name"]}
            if rec.get("domain")
            else None
        ),
        "lakehouse": part(rec.get("lakehouse")),
    }


def _not_a_decision(members: List[Dict[str, Any]], open_dest: set) -> bool:
    """Whether a Worklist card asks nothing of its own: each of its operations is a
    guided task, waits for other work, or only needs where its group lands (which an
    open Where it goes card asks). An operation a rule asks about is a decision."""

    from sempy_labs.migration._purview_to_fabric import _queues as queues
    from sempy_labs.migration._purview_to_fabric._policy import open_after_tasks

    for row in members:
        note = row.get("policy") or {}
        asked = queues.questions(row)
        if note.get("outcome") == "ask" and not note.get("exception"):
            if asked:
                return False
            continue
        if note.get("task"):
            waits = "connection" in note["task"] and "connection" in asked
            asked = open_after_tasks(asked, note)
            if waits and row.get("destination_group") not in open_dest:
                # Its landing waits for the connection task; Where it goes asks nothing.
                asked = [q for q in asked if q != "destination"]
        if any(
            q != "destination" or row.get("destination_group") not in open_dest
            for q in asked
        ):
            return False
    return True
