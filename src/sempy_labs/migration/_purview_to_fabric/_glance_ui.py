"""Object-centric views for the Decide screen: what each Purview object becomes in
Fabric and where, its curation, and the governance concepts that come later.

Mixed into the controller next to the destination map. Everything here reads the
inventory, the plan and the decisions; the only write is a deferral of a governance
concept, which has no plan effect (it changes no operation, signature or approval).
"""

import re
from collections import Counter
from typing import Any, Dict, Iterable, List, Optional

from sempy_labs.migration._purview_to_fabric import _glance as glance
from sempy_labs.migration._purview_to_fabric import _outcomes as outcomes
from sempy_labs.migration._purview_to_fabric._decision_flow import decision_source
from sempy_labs.migration._purview_to_fabric._timings import phase

OBJECT_PAGE = 25
# Worklist rows sent with their items; any other row's card is sent when it is opened.
WL_DETAIL = 30
# Glossaries shown on the glossary card (each with its first terms).
SECTION_CAP = 3
# Curation codes the browser draws, with the order chips appear in.
_CODES = [c for c, _, _ in glance.CURATION]


ASK_PREFIX = "worklist|"
# Answered requests shown in the Worklist rail (what the people you asked decided).
ANSWERED_CAP = 3


def _log_name_problem(what: str, count: int, why: str) -> None:
    """Names are display only, but a name Graph could not read is logged with why
    (the demo showed raw sign-ins with no hint of the cause)."""

    from sempy_labs.migration._purview_to_fabric._redaction import safe_detail
    from sempy_labs.migration._purview_to_fabric._timings import message

    line = f"{count} name(s) by {what} not read from Microsoft Entra: {safe_detail(why, 300)}"
    message(line)


def _last_segment(name: str) -> str:
    """The last "/" segment of a name, keeping "SAP S/4HANA)"-style parentheses whole."""
    parts = [p for p in name.split("/") if p]
    if not parts:
        return name
    out = parts.pop()
    while out.count("(") < out.count(")") and parts and not parts[-1].endswith(":"):
        out = parts.pop() + "/" + out
    return out


def _first_name(text: Optional[str]) -> str:
    """'Ren Ito (ren@contoso.com)' or 'Ren Ito · ren@contoso.com' -> 'Ren Ito'."""

    text = str(text or "").strip()
    return text.split(" (", 1)[0].split(" \u00b7 ", 1)[0].strip() or text


def _initials(text: Optional[str]) -> str:
    name = _first_name(text)
    if "@" in name and " " not in name:
        name = name.split("@", 1)[0]
    words = [w for w in re.split(r"[\s._-]+", name) if w]
    return "".join(w[0] for w in words[:2]).upper() or "?"


# Domain settings (FR-88): what is recommended, from what, as what in Fabric.
_SETTING_TEXT = {
    "assign_domain_role": ("administrators", "owners", "administrators"),
    "set_domain_certifiers": ("certifiers", "stewards", "certifiers"),
    "set_domain_default_label": (
        "default sensitivity label",
        "assets' labels",
        "default label",
    ),
}


class GlanceMixin:
    """Uses ``self.session``, ``self._ctx``, ``self.rows`` and ``self.widget``."""

    _glance_cache: Optional[tuple] = None
    _carried_cache: Optional[tuple] = None
    _conn_cache: Optional[List[Dict[str, Any]]] = None
    _objects_params: Optional[Dict[str, Any]] = None
    _wl_members: Optional[Dict[str, List[Dict[str, Any]]]] = None

    # -- asking someone else (FR-44) -------------------------------------------------------
    def _entra_name_of(self, principal: Optional[Dict[str, Any]]) -> Optional[str]:
        """The current name of a principal from the people list (by object ID), else
        as Microsoft Entra names it (read for the requests listed, in one batch)."""

        oid = str((principal or {}).get("object_id") or "").casefold()
        if oid and oid in (getattr(self, "_ask_names", None) or {}):
            return self._ask_names[oid]
        # Only people already read: Home on open never waits for the people list.
        people = (getattr(self, "_people_cache", None) or {}).get("people") or []
        if not oid or not people:
            return None
        return next(
            (
                p.get("name")
                for p in people
                if str(p.get("object_id") or "").casefold() == oid and p.get("name")
            ),
            None,
        )

    def _name_askers(self, comments: List[Dict[str, Any]]) -> None:
        """Name who asked and who was asked from Microsoft Entra, in one batched,
        cached lookup (a sender is often not in the migration workspace's people)."""

        ids = []
        for c in comments:
            ask = c.get("ask") or {}
            for principal in (
                c.get("author_identity"),
                (ask.get("assignee") or {}).get("principal"),
            ):
                oid = str((principal or {}).get("object_id") or "")
                if oid:
                    ids.append(oid)
        known = self.__dict__.setdefault("_ask_names", {})
        todo = [i for i in dict.fromkeys(ids) if i.casefold() not in known]
        if not todo or self.session is None:
            return
        try:
            with phase("names.entra_by_id"):
                found = self.session.fabric.resolve_directory_names(todo) or {}
        except Exception as exc:  # noqa: BLE001 - names are display only
            _log_name_problem("object IDs", len(todo), f"{type(exc).__name__}: {exc}")
            found = {}
        problems = {
            str((e or {}).get("problem"))
            for e in found.values()
            if not (e or {}).get("name") and (e or {}).get("problem")
        }
        missing = [i for i in todo if not (found.get(i) or {}).get("name")]
        if missing:
            _log_name_problem(
                "object IDs", len(missing), "; ".join(sorted(problems)) or "not found"
            )
        for oid, entry in found.items():
            if (entry or {}).get("name"):
                known[str(oid).casefold()] = str(entry["name"])

    def _person_names(self) -> Dict[str, str]:
        """``{sign-in (casefolded): display name}`` from what each person's own session
        recorded when it connected (the token's name), then the workspace people."""

        session = self.session
        events = session.state.records("events") if session and session.state else []
        cached = getattr(self, "_person_names_cache", None)
        if cached is not None and cached[0] == len(events):
            return cached[1]
        names: Dict[str, str] = {}
        for p in (getattr(self, "_people_cache", None) or {}).get("people") or []:
            if p.get("upn") and p.get("name") and p["name"] != p["upn"]:
                names[str(p["upn"]).casefold()] = str(p["name"])
        for e in sorted(events, key=lambda e: e.get("at") or ""):
            shown = (e.get("properties") or {}).get("display_name")
            if e.get("kind") == "connected" and shown and e.get("actor"):
                names[str(e["actor"]).casefold()] = str(shown)
        self._person_names_cache = (len(events), names)
        return names

    def _name_people(self, actors: Iterable[Any]) -> None:
        """Look up, in one batch, the sign-ins no session recorded a name for."""

        names = self._person_names()
        known = self.__dict__.setdefault("_upn_names", {})
        todo = [
            str(a)
            for a in dict.fromkeys(actors)
            if a
            and "@" in str(a)
            and str(a).casefold() not in names
            and str(a).casefold() not in known
        ]
        if not todo or self.session is None:
            return
        try:
            with phase("names.entra_by_sign_in"):
                found = self.session.fabric.resolve_user_names(todo) or {}
        except Exception as exc:  # noqa: BLE001 - names are display only
            _log_name_problem("sign-ins", len(todo), f"{type(exc).__name__}: {exc}")
            found = {}
        missing = [u for u in todo if not (found.get(u) or {}).get("name")]
        if missing:
            problems = {
                str((found.get(u) or {}).get("problem") or "not found") for u in missing
            }
            _log_name_problem("sign-ins", len(missing), "; ".join(sorted(problems)))
        for upn in todo:
            entry = found.get(upn) or {}
            known[upn.casefold()] = entry.get("name") or None

    def _person_label(self, actor: Any) -> Any:
        """A recorded actor (often a sign-in such as ``adi@contoso.com``) as the
        person's name; unchanged when no name is known."""

        if not actor or "@" not in str(actor):
            return actor
        text = str(actor)
        who, via, agent = text.partition(" via ")
        key = who.casefold()
        name = self._person_names().get(key)
        if name is None:
            if key not in self.__dict__.get("_upn_names", {}):
                self._name_people([who])
            name = self.__dict__.get("_upn_names", {}).get(key)
        return f"{name}{via}{agent}" if name else actor

    def _known_label(self, actor: Any) -> Any:
        """``_person_label`` without asking Microsoft Graph: recorded names only."""

        if not actor or "@" not in str(actor):
            return actor
        who, via, agent = str(actor).partition(" via ")
        key = who.casefold()
        name = self._person_names().get(key) or self.__dict__.get("_upn_names", {}).get(
            key
        )
        return f"{name}{via}{agent}" if name else actor

    def _name_run_senders(
        self, records: List[Dict[str, Any]], me: Dict[str, Any]
    ) -> None:
        from sempy_labs.migration._purview_to_fabric._proposals import asked_of

        if self.session is None:
            return
        known = self.__dict__.setdefault("_upn_names", {})
        for author in dict.fromkeys(
            c.get("author") for c in records if asked_of(c, me)
        ):
            if not author or "@" not in author or self._known_label(author) != author:
                continue
            name = self.session.fabric.notebook_user_name(author)
            if name:
                known[author.casefold()] = name

    def _ask_view(
        self, comment: Dict[str, Any], me: Dict[str, Any], *, lookup: bool = True
    ) -> Dict[str, Any]:
        from sempy_labs.migration._purview_to_fabric import _proposals as proposals
        from sempy_labs.migration._purview_to_fabric._delegation import same_identity

        ask = comment.get("ask") or {}
        assignee = ask.get("assignee") or {}
        to = assignee.get("actor")
        author = comment.get("author_identity") or {}
        # The person asked is named as Entra names them now (one name everywhere),
        # when they are in the migration workspace's people list.
        if lookup:
            to = self._entra_name_of(assignee.get("principal")) or self._person_label(
                to
            )
        else:
            # Before any lookup: the names already known here (each person's own
            # session recorded theirs when it connected), never the raw sign-in.
            to = self._entra_name_of(assignee.get("principal")) or self._known_label(to)
        by = comment.get("author")
        known_by = self._known_label(by)
        name_by = known_by if known_by != by else self._entra_name_of(author)
        if lookup:
            by = name_by or self._person_label(by)
        else:
            by = name_by or by
        resolution = comment.get("resolution") or {}
        return {
            "id": comment["comment_id"],
            "row": str(comment.get("subject") or "").split("|", 1)[-1],
            "label": ask.get("label"),
            "mode": ask.get("mode"),
            "note": comment.get("text") if ask.get("note") else "",
            "by": _first_name(by) or "Someone",
            "at": comment.get("created_at"),
            "to": _first_name(to),
            "initials": _initials(to),
            "mine": proposals.asked_of(comment, me),
            "by_me": same_identity(author, me)
            or (
                not author.get("object_id")
                and bool(me.get("name"))
                and comment.get("author") == me.get("name")
            ),
            "value": ask.get("value"),
            "value_label": ask.get("value_label"),
            "returned": (ask.get("returned") or {}).get("action"),
            "due": ask.get("due"),
            "ops": ask.get("ops") or 0,
            "open": not comment.get("resolved_by"),
            "answer": (
                {
                    "action": resolution.get("action"),
                    "by": _first_name(self._person_label(resolution.get("by"))),
                    "at": resolution.get("at"),
                    "value_label": resolution.get("value_label"),
                    "outcomes": resolution.get("outcomes"),
                    "note": resolution.get("note"),
                }
                if comment.get("resolved_by")
                else None
            ),
        }

    def _answered_asks(
        self,
        me: Dict[str, Any],
        records: Optional[List[Dict[str, Any]]] = None,
        *,
        lookup_names: bool = True,
    ) -> List[Dict[str, Any]]:
        """The latest answers (since this person's last visit) to requests they made
        or received."""

        from sempy_labs.migration._purview_to_fabric import _proposals as proposals
        from sempy_labs.migration._purview_to_fabric._planning import Decisions

        session = self.session
        if records is None:
            records = [
                c
                for c in proposals.asks(session.state)
                if str(c.get("subject") or "").startswith(ASK_PREFIX)
            ]
        subject = self._visit_subject() if hasattr(self, "_visit_subject") else None
        decisions = (
            self._ctx.decisions if self._ctx is not None else Decisions(session.state)
        )
        marker = decisions.get(subject, "visit") if subject else None
        since = (marker or {}).get("at") if isinstance(marker, dict) else ""
        answered = []
        for c in sorted(
            (c for c in records if c.get("resolved_by")),
            key=lambda c: c.get("resolved_at") or "",
            reverse=True,
        ):
            if (c.get("resolved_at") or "") <= (since or ""):
                break
            view = self._ask_view(c, me, lookup=lookup_names)
            if view["by_me"] or view["mine"]:
                answered.append(view)
            if len(answered) >= ANSWERED_CAP:
                break
        return answered

    def _wl_asks(
        self, rows: List[Dict[str, Any]], members: Dict[str, List[Dict[str, Any]]]
    ) -> Dict[str, Any]:
        """Who was asked to decide what: each row's open request (``ask``), the rows
        asked of this person or assigned to them (``mine``, by tenant and object ID,
        AC-44.7), and the latest answers to requests this person made or received."""

        from sempy_labs.migration._purview_to_fabric import _proposals as proposals
        from sempy_labs.migration._purview_to_fabric._delegation import same_identity

        self._wl_ops = {rid: [m["op_id"] for m in ms] for rid, ms in members.items()}
        session = self.session
        if session is None or session.state is None:
            return {"mine": 0, "waiting": 0, "answered": []}
        me = session._actor_identity()
        records = [
            c
            for c in proposals.asks(session.state)
            if str(c.get("subject") or "").startswith(ASK_PREFIX)
        ]
        open_by_row: Dict[str, Dict[str, Any]] = {}
        answered_by_row: Dict[str, Dict[str, Any]] = {}
        for c in records:
            view = self._ask_view(c, me)
            if view["mode"] == "run":
                continue  # shown on Run, not as a decision
            if not c.get("resolved_by"):
                open_by_row.setdefault(view["row"], view)
            elif view["answer"]["action"] != "withdrawn" and not same_identity(
                (c.get("resolution") or {}).get("by_identity"), me
            ):
                answered_by_row.setdefault(view["row"], view)
        # A request about something already decided or applied (no open row): it comes
        # back as a review row for the person asked, and for the person who asked.
        present = {r["id"] for r in rows}
        for rid, ask in open_by_row.items():
            if rid in present or not (ask["mine"] or ask["by_me"]):
                continue
            kind, _, rest = rid.partition(".")
            gid = rest if kind == "dest" else None
            op_id = rest if kind == "op" else None
            rows.append(
                {
                    "id": rid,
                    "type": "review",
                    "tier": "waiting",
                    "conf": None,
                    "stage": "Review",
                    "label": ask["label"] or "A decision",
                    "title": ask["label"] or "A decision",
                    "count": 0,
                    "gid": gid,
                    "op_id": op_id,
                    "from": {"i": "users", "name": f"Asked by {ask['by']}"},
                    "to": {"i": "check", "name": ask["value_label"] or "Review"},
                }
            )
            members.setdefault(rid, [])
        mine = 0
        for row in rows:
            ask = open_by_row.get(row["id"])
            if ask is not None:
                row["request"] = ask
            elif row["id"] in answered_by_row and not row.get("done"):
                # Someone answered in another session; this plan has not seen it yet.
                row["answered"] = answered_by_row[row["id"]]
            row["mine"] = bool(
                (ask and ask["mine"])
                or any(m.get("assigned_to_me") for m in members.get(row["id"]) or [])
            )
            mine += row["mine"] and (not row.get("done") or ask is not None)
        # Asked of you first (the requests themselves, then other work assigned to
        # you), then the usual tier order (a stable sort keeps it).
        rows.sort(key=lambda r: (not r.get("mine"), "request" not in r))
        answered = self._answered_asks(me, records)
        return {
            "mine": mine,
            "waiting": sum(1 for a in open_by_row.values() if a["by_me"]),
            "answered": answered,
        }

    def _glance_reset(self) -> None:
        self._glance_cache = None
        self._carried_cache = None
        self._conn_cache = None
        self._objects_params = None
        self._wl_members = None
        # The Fabric directory (and the tokens it shares with the sources) is per tenant.
        self._dest_cache = None

    # -- reads ---------------------------------------------------------------------------
    def _glance_index(self) -> Optional[glance.CurationIndex]:
        state = getattr(self.session, "state", None)
        snapshot = state.latest_snapshot() if state is not None else None
        if snapshot is None:
            return None
        sid = snapshot["snapshot_id"]
        if self._glance_cache is not None and self._glance_cache[0] == sid:
            return self._glance_cache[1]
        index = glance.CurationIndex(
            state.records("source_objects", snapshot_id=sid),
            state.records("relationships", snapshot_id=sid),
        )
        # Sensitivity labels are shown by name, not by their ID.
        try:
            index.label_names = {
                str(lab["id"]).lower(): lab.get("name") or lab["id"]
                for lab in self.session.fabric.list_labels() or []
            }
        except Exception:
            index.label_names = {}
        self._glance_cache = (sid, index)
        return index

    def _carried(self) -> Dict[str, set]:
        """Per source asset: the curation the plan writes to its matched Fabric item."""

        ctx = self._ctx
        if ctx is None:
            return {}
        key = (ctx.plan.get("plan_id"), ctx.plan.get("revision"), id(ctx.ops))
        if self._carried_cache is not None and self._carried_cache[0] == key:
            return self._carried_cache[1]
        carried: Dict[str, set] = {}
        for op in ctx.ops.values():
            code = glance._CARRIERS.get(op.get("kind"))
            if not code or op.get("included") is False:
                continue
            if op.get("status") in ("excluded", "deferred", "noop"):
                continue
            for k in op.get("source_keys") or []:
                carried.setdefault(k, set()).add(code)
        self._carried_cache = (key, carried)
        return carried

    def _connections_known(self) -> List[Dict[str, Any]]:
        """The connections the person can use (read once; none when unreadable)."""

        listed = getattr(self.widget, "connections", None)
        if listed:
            return list(listed)
        if self._conn_cache is None:
            lister = getattr(
                getattr(self.session, "fabric", None), "list_connections", None
            )
            try:
                self._conn_cache = list(lister() or []) if callable(lister) else []
            except Exception:
                self._conn_cache = []
        return self._conn_cache

    def _mapped_concepts(self) -> set:
        """Concept kinds (``glossary_terms``, ...) the adopted policy maps to something
        other than a deferral (FR-93)."""

        from sempy_labs.migration._purview_to_fabric import _policy as policy_rules

        try:
            current = self.session.policy() if self.session is not None else None
        except Exception:  # noqa: BLE001 - no readable policy: nothing is mapped
            current = None
        if current is None:
            return set()
        concepts = (current.mappings or {}).get("concepts") or {}
        return {
            policy_rules.CONCEPTS[c]
            for c, target in concepts.items()
            if c in policy_rules.CONCEPTS
            and str((target or {}).get("to") or "defer") != "defer"
        }

    def _concept_deferrals(self) -> Dict[str, Dict[str, Any]]:
        """``{kind: {"by", "at", "reason"}}`` for each concept kind currently deferred."""

        state = getattr(self.session, "state", None)
        if state is None:
            return {}
        latest: Dict[str, Dict[str, Any]] = {}
        for record in state.records("decisions"):
            subject = str(record.get("source_key") or "")
            if record.get("choice") != glance.DEFER_ASPECT or not subject.startswith(
                glance.CONCEPT_PREFIX
            ):
                continue
            at = (record.get("provenance") or {}).get("decided_at") or ""
            kind = subject.split("|", 1)[1]
            if kind not in latest or at >= latest[kind]["_at"]:
                latest[kind] = dict(record, _at=at)
        # A rule's deferral (the policy) applies where the person recorded nothing.
        for (subject, aspect), record in (
            getattr(state, "policy_overlay", None) or {}
        ).items():
            if aspect != glance.DEFER_ASPECT or not str(subject).startswith(
                glance.CONCEPT_PREFIX
            ):
                continue
            latest.setdefault(str(subject).split("|", 1)[1], dict(record, _at=""))
        found = {}
        for kind, record in latest.items():
            value = (record.get("destination") or {}).get("value")
            if isinstance(value, dict) and value.get("status") == "deferred":
                provenance = record.get("provenance") or {}
                found[kind] = {
                    "by": provenance.get("actor"),
                    "at": provenance.get("decided_at"),
                    "reason": value.get("reason"),
                }
        return found

    # -- pieces of a row -----------------------------------------------------------------
    def _op_of(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return (
            self._ctx.ops.get(row["op_id"]) if self._ctx is not None else None
        ) or {}

    def _primary_key(
        self, index: Optional[glance.CurationIndex], row: Dict[str, Any]
    ) -> Optional[str]:
        """The Purview object an operation stands for: for a mirror, its database."""

        keys = self._op_of(row).get("source_keys") or []
        if index is not None and "mirror" in str(row.get("kind")):
            for k in keys:
                obj = index.by_key.get(k) or {}
                if glance.asset_kind(obj.get("source_type")) == "database":
                    return k
        return keys[0] if keys else None

    def _item_view(
        self, index: glance.CurationIndex, carried: Dict[str, set], row: Dict[str, Any]
    ) -> Dict[str, Any]:
        """One Purview object and the Fabric object it becomes, with its curation."""

        op = self._op_of(row)
        key = self._primary_key(index, row)
        obj = index.by_key.get(key) if key else None
        name = (obj or {}).get("name") or row.get("source_label") or row.get("title")
        destination = op.get("destination") or {}
        dest = destination.get("name") or (op.get("after") or {}).get("name")
        if row.get("access_mapping") or (obj or {}).get("object_type") in (
            "policy",
            "metadata_policy",
        ):
            # A Purview policy's name is an internal ID (dgpolicy_businessdomain_...):
            # name the role it grants and where, never the policy object.
            name = row.get("source_label") or "Purview role"
            dest = " · ".join(
                str(v)
                for v in (row.get("destination_label"), row.get("fabric_role"))
                if v
            )
        if row.get("kind") == "guided_landing":
            dest = "set up manually"
        return {
            "o": row["op_id"],
            "n": glance.short_text(str(name), 90) or "",
            "i": (
                "purview_domain"
                if "domain" in str(row.get("kind"))
                else glance.source_icon(
                    row.get("source"), (obj or {}).get("source_type")
                )
            ),
            "d": glance.short_text(str(dest or ""), 90) or "",
            "j": glance.fabric_icon(row.get("kind")),
            "c": [
                [code, outcome]
                for code, outcome, _, _ in (
                    index.outcomes(key, carried.get(key, ())) if key else []
                )
            ],
        }

    def _object_name(
        self, index: Optional[glance.CurationIndex], row: Dict[str, Any]
    ) -> Optional[str]:
        """The name of the one Purview object an operation is about."""

        op = self._op_of(row)
        if "mirror" in str(row.get("kind")) or "domain" in str(row.get("kind")):
            name = (op.get("destination") or {}).get("name") or row.get("source_label")
        else:
            keys = op.get("source_keys") or []
            obj = index.by_key.get(keys[0]) if index is not None and keys else None
            name = (obj or {}).get("name") or row.get("source_label")
        return glance.short_text(str(name), 80) if name else None

    @staticmethod
    def _members_sorted(members: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        return sorted(
            members, key=lambda r: str(r.get("source_label") or r.get("title") or "")
        )

    def _travel(
        self,
        index: glance.CurationIndex,
        carried: Dict[str, set],
        members: Iterable[Dict[str, Any]],
    ) -> List[List[Any]]:
        """``[[code, outcome, items, [top values]], ...]``: what travels with a decision."""

        counts: Dict[tuple, int] = {}
        values: Dict[tuple, Counter] = {}
        seen = set()
        for row in members:
            keys = self._op_of(row).get("source_keys") or []
            # A mirror carries its database and every table it replicates.
            for key in keys if "mirror" in str(row.get("kind")) else keys[:1]:
                if key in seen:
                    continue
                seen.add(key)
                for code, outcome, _, _ in index.outcomes(key, carried.get(key, ())):
                    counts[(code, outcome)] = counts.get((code, outcome), 0) + 1
                    bucket = values.setdefault((code, outcome), Counter())
                    for v in index.curation(key).get(code) or []:
                        bucket[v] += 1
        result = []
        for code in _CODES:
            for outcome in (glance.GO, glance.LATER, glance.KEPT):
                n = counts.get((code, outcome))
                if n:
                    top = [v for v, _ in values[(code, outcome)].most_common(3)]
                    result.append([code, outcome, n, top])
        return result

    def _row_items(
        self,
        index: Optional[glance.CurationIndex],
        members: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        if index is None or not members:
            return {"items": [], "items_total": len(members or []), "travel": []}
        carried = self._carried()
        ordered = self._members_sorted(members)
        return {
            "items": [
                self._item_view(index, carried, r) for r in ordered[: glance.ITEM_CAP]
            ],
            "items_total": len({queues_item_key(r) for r in members}),
            "travel": self._travel(index, carried, members),
        }

    # -- the rows ------------------------------------------------------------------------
    def _defer_rows(
        self, index: Optional[glance.CurationIndex]
    ) -> List[Dict[str, Any]]:
        """One High-confidence "keep for later" decision per governance concept kind
        that Fabric cannot receive yet and the inventory holds."""

        if index is None:
            return []
        deferred = self._concept_deferrals()
        mapped = self._mapped_concepts()
        rows = []
        for spec in glance.COMING_LATER:
            concepts = index.concept_objects(spec["kind"])
            if not concepts or spec["kind"] in mapped:
                # A policy that maps the concept (to tags) decided it: not kept for later.
                continue
            done = deferred.get(spec["kind"])
            n = len(concepts)
            sections = None
            if spec["kind"] == "glossary_terms":
                # Glossaries are tenant-wide: each glossary is shown with its own terms.
                # A Data Map glossary has no collection or domain, so the glossaries
                # this migration's assets actually use come first (then the others),
                # and within one, the terms in use come first.
                usage = index.concept_usage("glossary_terms")
                by_glossary: Dict[str, List[Dict[str, Any]]] = {}
                for obj in concepts:
                    by_glossary.setdefault(index.glossary_name(obj), []).append(obj)

                def used(members):
                    return len(
                        set().union(
                            *(usage.get(o["object_key"], set()) for o in members)
                        )
                    )

                for members in by_glossary.values():
                    members.sort(
                        key=lambda o: (
                            -len(usage.get(o["object_key"], ())),
                            str(o.get("name") or ""),
                        )
                    )
                ordered = sorted(
                    by_glossary.items(), key=lambda x: (-used(x[1]), -len(x[1]), x[0])
                )
                sections = [
                    {
                        "name": name,
                        "count": len(members),
                        "concepts": [
                            glance.concept_config(o)
                            for o in members[: glance.CONCEPT_CAP]
                        ],
                    }
                    for name, members in ordered[:SECTION_CAP]
                ]
            rows.append(
                {
                    "id": f"defer.{spec['kind']}",
                    "type": "defer",
                    "tier": "high",
                    "conf": "high",
                    "stage": "Coming later",
                    "kind": spec["kind"],
                    "label": spec["label"],
                    "title": f"{spec['label']}: keep for later",
                    "count": n,
                    "done": bool(done),
                    "deferred": done,
                    "missing": spec["missing"],
                    "why": spec["why"],
                    # AC-87.2: kept today; the governance workspace is its intended home.
                    "home": (
                        "Intended home in Fabric: the governance workspace of each "
                        "domain (ws-gov-<domain>); nothing is written for it today."
                    ),
                    "assets": index.assets_carrying(spec["kind"]),
                    "concepts": [
                        glance.concept_config(o) for o in concepts[: glance.CONCEPT_CAP]
                    ],
                    "concepts_total": n,
                    "sections": sections,
                    "sections_total": (
                        len({index.glossary_name(o) for o in concepts})
                        if sections is not None
                        else 0
                    ),
                    "from": {
                        "i": spec["icon"],
                        "type": "Governance concept",
                        "name": spec["label"],
                        "sub": f"{n:,} {spec['one'] if n == 1 else spec['label'].lower()}",
                    },
                    "to": {
                        "i": "later",
                        "type": "Kept for later",
                        "name": "Not in Fabric yet",
                        "sub": spec["missing"],
                        "tone": "later",
                    },
                    "where": [],
                }
            )
        return rows

    def _describe_dest_row(
        self,
        row: Dict[str, Any],
        g: Dict[str, Any],
        index: Optional[glance.CurationIndex],
    ) -> None:
        members = g.get("_members") or []
        family = g["family"]
        sources = Counter(m.get("source") or "Other" for m in members)
        top = [s for s, _ in sources.most_common(2)]
        more = len(sources) - len(top)
        n = g["open"] or g["items"]
        kind = "create_shortcut" if family == "shortcut" else "create_mirror"
        mirrors = sum(1 for m in members if "mirror" in str(m.get("kind")))
        shortcuts = len(members) - mirrors
        if len(g.get("fams") or ()) > 1:
            to_type = "Shortcuts and mirrored databases"
            to_name = (
                f"{shortcuts:,} shortcut{'' if shortcuts == 1 else 's'}, "
                f"{mirrors:,} mirrored database{'' if mirrors == 1 else 's'}"
            )
        else:
            to_type = glance.fabric_type(kind, 2)
            to_name = (
                f"{n:,} {'shortcut' if family == 'shortcut' else 'mirrored database'}"
                f"{'' if n == 1 else 's'}"
            )
        rec = row.get("rec")
        row.update(
            {
                "tier": (rec or {}).get("confidence") or "low",
                "title": g["label"],
                "ask": "Where should it land?",
                "from": {
                    "i": "folder",
                    "type": "Purview collection",
                    "name": g["label"],
                    "sub": f"{n:,} item{'' if n == 1 else 's'} \u00b7 {', '.join(top)}"
                    + (f" +{more}" if more > 0 else ""),
                },
                "to": {
                    "i": glance.fabric_icon(kind),
                    "type": to_type,
                    "name": to_name,
                    "short": (
                        f"{n:,} item{'' if n == 1 else 's'}"
                        if mirrors and shortcuts
                        else to_name
                    ),
                    "sub": "read in place" if family == "shortcut" else "replicated",
                    "tone": "fab",
                },
                "where": glance.crumb_of_entry(g.get("entry"), g.get("value"))
                or glance.crumb_of_rec(rec),
                "where_is": "set" if g.get("entry") else "recommended" if rec else "",
            }
        )
        row["conf"] = row["tier"]

    def _describe_group_row(
        self,
        row: Dict[str, Any],
        members: List[Dict[str, Any]],
        index: Optional[glance.CurationIndex],
    ) -> None:
        first = members[0] if members else {}
        kind = row.get("kind")
        aspects = [d.get("aspect") for d in row.get("decisions") or []]
        account = first.get("account") or ""
        if account.endswith(":"):
            account = ""
        source = first.get("source") or ""
        single = self._object_name(index, first) if len(members) == 1 else None
        n = row.get("count") or 0
        lands = row.get("lands") or {}
        where = glance.crumb_of_entry(lands.get("entry"))
        if row.get("guided"):
            tier, ask = "guided", "Set it up manually"
            to = {
                "i": "guided",
                "type": "Manual",
                "name": "Manual landing",
                "sub": "follow the steps, then acknowledge",
                "tone": "guided",
            }
        elif "connection" in aspects:
            tier = (
                glance.connection_confidence(source, account, self._connections_known())
                or "low"
            )
            ask = "Which connection reads it?"
            to = {
                "i": glance.fabric_icon(kind),
                "type": glance.fabric_type(kind, n),
                "name": f"{n:,} {glance.fabric_type(kind, n).lower().replace('onelake ', '')}",
                "sub": "need a Fabric connection",
                "tone": "fab",
            }
        else:
            tier, ask = "low", "Needs your answer"
            to = {
                "i": glance.fabric_icon(kind),
                "type": glance.fabric_type(kind, n),
                "name": f"{n:,} {glance.fabric_type(kind, n).lower()}",
                "sub": "",
                "tone": "fab",
            }
        if kind in _SETTING_TEXT:
            what, source_text, fabric_text = _SETTING_TEXT[kind]
            src_type = f"Purview domain {source_text}"
            fab_type = f"Fabric domain {fabric_text}"
            if first.get("access_mapping"):
                # A Purview role mapped to a Fabric role (Policy > People and access),
                # not the domain's own administrators setting.
                src_type = (
                    "Purview "
                    + str(first.get("source_label") or "role").split(" · ")[-1].lower()
                )
                fabric_text = str(first.get("fabric_role") or what).lower()
                fab_type = f"Fabric domain {fabric_text}"
                what = f"{fabric_text} of this domain"
            domain = first.get("destination_label") or row.get("label") or ""
            rec = first.get("recommendation") or {}
            tier = rec.get("confidence") or "low"
            ask = f"Approve the {what}?"
            frm = {
                "i": "purview_domain",
                "type": src_type,
                "name": domain,
                "sub": "",
            }
            to = {
                "i": "fabric_domain",
                "type": fab_type,
                "name": rec.get("label") or what,
                "sub": "only after you approve",
                "tone": "fab",
            }
            aspect = first.get("choice_aspect")
            if rec.get("value") and aspect:
                row["rec_choice"] = {
                    "aspect": aspect,
                    "value": rec["value"],
                    "text": rec.get("label"),
                    "confidence": tier,
                    "reason": rec.get("reason"),
                }
            single = f"{domain}: {what}"
        elif kind in ("create_domain", "reuse_domain"):
            frm = {
                "i": "purview_domain",
                "type": (
                    "Purview governance domain"
                    if single
                    else "Purview governance domains"
                ),
                "name": single or f"{n:,} domains",
                "sub": "",
            }
            reuse = next(
                (d for d in row.get("decisions") or [] if d.get("aspect") == "reuse"),
                None,
            )
            existing = [
                o for o in (reuse or {}).get("options") or [] if o[0] != "defer"
            ]
            if single:
                to = {
                    "i": "fabric_domain",
                    "type": "Fabric domain",
                    "name": first.get("destination_label") or single,
                    "sub": (
                        "exists: reuse it, rename or keep for later" if reuse else ""
                    ),
                    "tone": "fab",
                }
            if (
                reuse
                and len(existing) == 1
                and str(existing[0][1]).startswith("Reuse existing")
            ):
                # Exactly one Fabric domain has this name: reusing it is the clear answer.
                tier = "high"
                row["rec_choice"] = {
                    "aspect": "reuse",
                    "value": existing[0][0],
                    "text": f"Reuse the Fabric domain '{first.get('destination_label') or single}'",
                    "confidence": "high",
                    "reason": "A Fabric domain already has exactly this name. Reusing it adds nothing new; its description is kept as it is unless you choose otherwise.",
                }
                to["sub"] = "exists \u00b7 reused, not created"
        else:
            frm = {
                "i": glance.source_icon(source),
                "type": source or "Purview source",
                "name": single or account or row.get("label") or "",
                "sub": (
                    f"{account} \u00b7 1 item"
                    if single and account
                    else f"{n:,} item{'' if n == 1 else 's'}"
                ),
            }
        row.update(
            {
                "tier": tier,
                "conf": tier,
                "title": single or account or row.get("label"),
                "ask": ask,
                "from": frm,
                "to": to,
                "where": where,
                # A domain has no place in a workspace: no location is shown for it.
                "where_is": (
                    "none" if "domain" in str(kind) else "set" if where else ""
                ),
            }
        )

    def _attach_items(
        self, rows: List[Dict[str, Any]], members: Dict[str, list]
    ) -> None:
        """Items and travelling curation for the first rows; the rest come on request."""

        self._wl_members = members
        try:
            index = self._glance_index()
        except Exception:
            index = None
        for position, row in enumerate(rows):
            if row.get("type") in ("defer", "review") or "domain" in str(
                row.get("kind") or ""
            ):
                continue
            if position < WL_DETAIL:
                row.update(self._row_items(index, members.get(row["id"]) or []))
            else:
                row["items_total"] = len(
                    {queues_item_key(r) for r in members.get(row["id"]) or []}
                )

    def wl_card(self, data: Dict[str, Any]) -> None:
        """The items and travelling curation of one Worklist decision (light)."""

        row_id = str(data.get("id") or "")
        members = (self._wl_members or {}).get(row_id)
        if members is None:
            self.widget.wl_card = {"id": row_id, "missing": True}
            return
        self.widget.wl_card = dict(
            self._row_items(self._glance_index(), members), id=row_id
        )

    # -- All items and Explore: objects and concepts --------------------------------------
    _PRIMARY_KINDS = (
        "create_shortcut",
        "reuse_shortcut",
        "create_mirror",
        "reuse_mirror",
        "guided_landing",
    )

    def _ops_by_asset(self) -> Dict[str, List[Dict[str, Any]]]:
        """Operation rows by the Purview asset they come from (first source key)."""

        ctx = self._ctx
        key = (
            (
                ctx.plan.get("plan_id"),
                ctx.plan.get("revision"),
                id(ctx.ops),
                len(self.rows),
            )
            if ctx is not None
            else None
        )
        cached = getattr(self, "_ops_by_asset_cache", None)
        if cached is not None and cached[0] == key:
            return cached[1]
        found: Dict[str, List[Dict[str, Any]]] = {}
        for row in self.rows or []:
            keys = self._op_of(row).get("source_keys") or []
            # A mirrored database stands for every table it replicates.
            for k in keys if "mirror" in str(row.get("kind")) else keys[:1]:
                found.setdefault(k, []).append(row)
        self._ops_by_asset_cache = (key, found)
        return found

    def _tier_of_ops(self) -> Dict[str, str]:
        tiers = {}
        rows = ((getattr(self.widget, "decide", None) or {}).get("worklist") or {}).get(
            "rows"
        ) or []
        tier_by_id = {r["id"]: r.get("tier") for r in rows}
        for row_id, members in (self._wl_members or {}).items():
            tier = tier_by_id.get(row_id)
            if tier:
                for m in members:
                    tiers[m["op_id"]] = tier
        return tiers

    def _becomes(
        self, rows: List[Dict[str, Any]], asset: Dict[str, Any], entries: Dict[str, Any]
    ) -> Dict[str, Any]:
        """What one asset becomes in Fabric, and where."""

        primary = next(
            (r for r in rows if r.get("kind") in self._PRIMARY_KINDS),
            rows[0] if rows else None,
        )
        if primary is None:
            disposition = asset.get("disposition") or ""
            return {
                "i": "later",
                "type": "Not landed in Fabric",
                "name": (
                    "Kept in the record"
                    if disposition.lower().startswith("preserve")
                    else (asset.get("destination") or "No Fabric landing")
                ),
                "tone": "later",
                "where": [],
            }
        op = self._op_of(primary)
        dest = (op.get("destination") or {}).get("name") or primary.get(
            "destination_label"
        )
        gid = primary.get("destination_group")
        entry = entries.get(gid) if gid else None
        if gid and gid not in entries:
            from sempy_labs.migration._purview_to_fabric import (
                _destinations as destinations,
            )

            value = (
                destinations.entry(self._ctx.decisions, gid)
                if self._ctx is not None
                else None
            )
            entry = entries[gid] = (
                (self._entry_summary(gid, value), value) if value else None
            )
        return {
            "i": glance.fabric_icon(primary.get("kind")),
            "type": glance.fabric_type(primary.get("kind")),
            "name": (
                "Set up manually"
                if primary.get("kind") == "guided_landing"
                else glance.short_text(str(dest or ""), 90)
            ),
            "tone": "guided" if primary.get("kind") == "guided_landing" else "fab",
            "where": glance.item_crumb(
                glance.crumb_of_entry(*entry) if entry else [], primary.get("kind")
            ),
            "op": primary["op_id"],
            "status": primary.get("status"),
            "outcome": self._change_outcomes().get(primary["op_id"])
            or outcomes.outcome_of_status(primary.get("status")),
        }

    STALE_DAYS = 365

    def estate_view(self, data: Dict[str, Any]) -> None:
        """How ready the estate's assets are for Fabric (Discover): the share curated,
        with owners, with a sensitivity label, and not changed for a year. Light."""

        import time

        from sempy_labs.migration._purview_to_fabric import _policy as policy_rules

        index = self._glance_index()
        assets = self._asset_index()
        found = {"assets": len(assets), "curated": 0, "owners": 0, "labels": 0}
        found.update(stale=0, dated=0, stale_days=self.STALE_DAYS)
        if index is not None:
            now = time.time()
            for key in assets:
                cur = index.curation(key)
                found["curated"] += bool(cur)
                found["owners"] += "owner" in cur
                found["labels"] += "label" in cur
                payload = (index.by_key.get(key) or {}).get("payload") or {}
                attributes = payload.get("attributes") or {}
                ages = [
                    a
                    for a in (
                        policy_rules._epoch_days(x, now)
                        for x in (
                            payload.get("updateTime"),
                            attributes.get("modifiedTime"),
                            attributes.get("lastModifiedTime"),
                            attributes.get("lastAltered"),
                        )
                    )
                    if a is not None
                ]
                if ages:
                    found["dated"] += 1
                    found["stale"] += min(ages) > self.STALE_DAYS
        coverage = dict(getattr(self.widget, "coverage", None) or {})
        coverage["readiness"] = dict(found, snapshot_id=coverage.get("snapshot_id"))
        self.widget.coverage = coverage

    def objects_view(self, data: Dict[str, Any]) -> None:
        """One page of Purview objects (assets with their curation and what they become)
        or of governance concepts (with their configuration). Light."""

        params = self._objects_params = dict(
            self._objects_params or {"mode": "objects", "offset": 0}
        )
        for k in (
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
            "node",
            "stype",
        ):
            if k in data:
                params[k] = str(data.get(k) or "")
                params["offset"] = 0
        if "offset" in data:
            params["offset"] = max(0, int(data.get("offset") or 0))
        index = self._glance_index()
        if index is None:
            self.widget.objects = {"params": params, "rows": [], "rows_total": 0}
            return
        if params.get("mode") == "concepts":
            page = self._concept_page(index, params)
        elif params.get("mode") == "changes":
            page = self._change_page(params)
        else:
            page = self._object_page(index, params)
        if params.get("lens"):
            self._explore_decorate(page, params)
        self.widget.objects = page

    def _object_page(
        self, index: glance.CurationIndex, params: Dict[str, Any]
    ) -> Dict[str, Any]:
        query = str(params.get("query") or "").strip().casefold()
        code = params.get("curation") or ""
        status = params.get("status") or ""
        coll = params.get("coll") or ""
        outcome = params.get("outcome") or ""
        source = params.get("source") or ""
        dest = params.get("dest") or ""
        by = params.get("by") or ""
        by_asset = self._ops_by_asset()
        assets = self._asset_index()
        tree = self._object_tree(by_asset, assets)
        crumbs: Dict[Any, Any] = {}
        of = self._change_outcomes()
        facets: Dict[str, Dict[str, int]] = {
            "outcome": {},
            "source": {},
            "by": {},
            "handed": {},
        }
        pool = []
        for key, asset in assets.items():
            if (
                query
                and query not in str(asset.get("name") or "").casefold()
                and query not in str(asset.get("qualified_name") or "").casefold()
            ):
                continue
            if code and not index.curation(key).get(code):
                continue
            if coll and (index.collection_name(key) or "") != coll:
                continue
            if params.get("stype") and asset.get("source_type") != params["stype"]:
                continue
            rows = by_asset.get(key) or []
            if status == "landing" and not rows:
                continue
            if status == "unmoved" and rows:
                continue
            if status == "needs" and not any(
                r.get("status") == "needs_decision" for r in rows
            ):
                continue
            primary = self._primary_row(rows)
            op_id = primary["op_id"] if primary else ""
            if params.get("src") and not (
                primary and self._src_match(primary["op_id"], params["src"])
            ):
                continue
            # A tree node is its path: "Domain" or "Domain > Workspace".
            path = (
                " \u203a ".join(self._dest_path(primary, crumbs))
                if params.get("lens") and primary
                else " \u203a ".join(tree["of"].get(op_id, ()))
            )
            if dest and path != dest and not path.startswith(dest + " \u203a "):
                continue
            facts = (
                (
                    (
                        of.get(primary["op_id"])
                        or outcomes.outcome_of_status(primary.get("status"))
                    )
                    if primary
                    else ""
                ),
                str(asset.get("source") or ""),
                self._decided_by(primary) if primary else "",
            )
            for name, value in zip(("outcome", "source", "by"), facts):
                if value:
                    facets[name][value] = facets[name].get(value, 0) + 1
            handed = any(r.get("handed") for r in rows)
            if handed:
                facets["handed"]["count"] = facets["handed"].get("count", 0) + 1
            if (
                (outcome and outcome != "handed" and facts[0] != outcome)
                or (outcome == "handed" and not handed)
                or (source and facts[1] != source)
                or (by and facts[2] != by)
            ):
                continue
            pool.append(
                (index.collection_name(key) or "", str(asset.get("name") or ""), key)
            )
        pool.sort(key=lambda x: (x[0].casefold(), x[1].casefold()))
        if params.get("_collect"):
            self._collected = [r for _, _, k in pool for r in by_asset.get(k) or []]
            return {}
        offset = min(int(params.get("offset") or 0), max(0, len(pool) - 1))
        offset -= offset % OBJECT_PAGE
        params["offset"] = offset
        carried = self._carried()
        tiers = self._tier_of_ops()
        entries: Dict[str, Any] = {}
        rows = []
        for coll, name, key in pool[offset:][:OBJECT_PAGE]:
            asset = assets[key]
            becomes = self._becomes(by_asset.get(key) or [], asset, entries)
            rows.append(
                {
                    "key": key,
                    "name": glance.short_text(name, 90) or key,
                    "type": glance.short_text(str(asset.get("source_type") or ""), 50),
                    "source": asset.get("source"),
                    "kind": glance.asset_kind(asset.get("source_type")),
                    "i": glance.source_icon(
                        asset.get("source"), asset.get("source_type")
                    ),
                    "coll": coll,
                    "becomes": becomes,
                    "cur": index.outcomes(key, carried.get(key, ())),
                    "tier": tiers.get(becomes.get("op") or ""),
                    "handed": next(
                        (
                            r["handed"]
                            for r in by_asset.get(key) or []
                            if r.get("handed")
                        ),
                        None,
                    ),
                }
            )
            if params.get("lens"):
                rows[-1].update(self._item_changes(by_asset.get(key) or []))
                rows[-1]["item"] = str(key)
        return {
            "params": params,
            "rows": rows,
            "rows_total": len(pool),
            "offset": offset,
            "page": OBJECT_PAGE,
            "total_assets": len(assets),
            "unmoved": sum(1 for k in assets if not by_asset.get(k)),
            "facets": facets,
            "tree": tree["nodes"],
        }

    def _dest_path(self, row: Dict[str, Any], crumbs: Dict[Any, Any]) -> tuple:
        """Where one change lands: (domain, workspace, item), as far as it is known."""

        from sempy_labs.migration._purview_to_fabric import (
            _destinations as destinations,
        )

        gid = row.get("destination_group")
        if gid not in crumbs:
            value = (
                destinations.entry(self._ctx.decisions, gid)
                if gid and self._ctx is not None
                else None
            )
            crumb = (
                glance.crumb_of_entry(destinations.summarize(value), value)
                if value
                else []
            )
            crumbs[gid] = tuple(str(c.get("n") or "") for c in crumb if c.get("n"))[:3]
        if crumbs[gid]:
            return crumbs[gid]
        if row.get("kind") == "guided_landing":
            return ("Manual setup",)
        return ("No place yet",)

    def _change_outcomes(self) -> Dict[str, str]:
        """Each change's outcome, as the policy counts it (so the Plan's counts are the
        Overview's); by status when the engine cannot say."""

        ctx = self._ctx
        key = (
            (
                ctx.plan.get("plan_id"),
                ctx.plan.get("revision"),
                id(ctx.ops),
                len(self.rows),
            )
            if ctx is not None
            else None
        )
        cached = getattr(self, "_change_outcomes_cache", None)
        if cached is not None and cached[0] == key:
            return cached[1]
        found: Dict[str, str] = {}
        if ctx is not None and self.session is not None:
            try:
                buckets = self.session.outcome_buckets(
                    [self._op_of(r) for r in self.rows]
                )
                found = {k: outcomes.outcome_of_bucket(b) for k, b in buckets.items()}
            except Exception:
                found = {}
        self._change_outcomes_cache = (key, found)
        return found

    def _change_page(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """One page of changes (operations): what each one does and where it lands,
        with a destinations tree (domain, workspace, item) and outcome facets."""

        query = str(params.get("query") or "").strip().casefold()
        outcome = params.get("outcome") or ""
        source = params.get("source") or ""
        dest = params.get("dest") or ""
        by = params.get("by") or ""
        assets = self._asset_index()
        crumbs: Dict[Any, Any] = {}
        facets: Dict[str, Dict[str, int]] = {
            "outcome": {},
            "source": {},
            "by": {},
            "kind": {},
            "handed": {},
        }
        domains: Dict[str, Dict[str, Any]] = {}
        of = self._change_outcomes()
        pool = []
        for row in self.rows or []:
            keys = self._op_of(row).get("source_keys") or []
            asset = assets.get(keys[0]) if keys else None
            path = self._dest_path(row, crumbs)
            oc = of.get(row["op_id"]) or outcomes.outcome_of_status(row.get("status"))
            needs = oc == "needs"
            node = domains.setdefault(
                path[0], {"n": path[0], "count": 0, "needs": 0, "ws": {}}
            )
            node["count"] += 1
            node["needs"] += needs
            if len(path) > 1:
                ws = node["ws"].setdefault(
                    path[1], {"n": path[1], "count": 0, "needs": 0, "items": {}}
                )
                ws["count"] += 1
                ws["needs"] += needs
                if len(path) > 2:
                    it = ws["items"].setdefault(
                        path[2], {"n": path[2], "count": 0, "needs": 0}
                    )
                    it["count"] += 1
                    it["needs"] += needs
            text = " \u203a ".join(path)
            if dest and text != dest and not text.startswith(dest + " \u203a "):
                continue
            if params.get("src") and not self._src_match(row["op_id"], params["src"]):
                continue
            if params.get("concept_only") and not self._is_concept_change(
                row, params.get("ckind") or ""
            ):
                continue
            if query and not any(
                query in str(row.get(k) or "").casefold()
                for k in ("title", "source_label", "destination_label")
            ):
                continue
            facts = (
                oc,
                str((asset or {}).get("source") or row.get("source") or ""),
                self._decided_by(row),
                row.get("kind") or "",
            )
            for name, value in zip(("outcome", "source", "by", "kind"), facts):
                if value:
                    facets[name][value] = facets[name].get(value, 0) + 1
            if row.get("handed"):
                facets["handed"]["count"] = facets["handed"].get("count", 0) + 1
            if (
                (outcome and outcome != "handed" and facts[0] != outcome)
                or (outcome == "handed" and not row.get("handed"))
                or (source and facts[1] != source)
                or (by and facts[2] != by)
                or (params.get("kind") and facts[3] != params["kind"])
                or (
                    params.get("rule")
                    and not (
                        decision_source(row) in ("your_rules", "profile_rules")
                        and not row.get("rule")
                        and params["rule"] == (row.get("policy") or {}).get("rule")
                    )
                )
                or (
                    params.get("overrides")
                    and not (
                        decision_source(row) == "you"
                        and row.get("overrides_rule") == params["overrides"]
                    )
                )
            ):
                continue
            pool.append(
                (
                    text.casefold(),
                    str(row.get("source_label") or "").casefold(),
                    row,
                    asset,
                    path,
                )
            )
        group = params.get("group") or "destination"

        def group_key(entry):
            row = entry[2]
            if group == "source":
                return str(
                    (entry[3] or {}).get("source") or row.get("source") or "Purview"
                )
            if group == "rule":
                return str(
                    row.get("rule")
                    or (row.get("policy") or {}).get("title")
                    or {
                        "you": "Your decisions",
                        "recommendation": "Recommendation",
                        "nobody": "Nobody yet",
                    }.get(decision_source(row), "Rule")
                )
            return " \u203a ".join(entry[4][:2])

        pool.sort(key=lambda x: (group_key(x).casefold(), x[1], x[2]["op_id"]))
        if params.get("_collect"):
            self._collected = [entry[2] for entry in pool]
            return {}
        offset = min(int(params.get("offset") or 0), max(0, len(pool) - 1))
        offset -= offset % OBJECT_PAGE
        params["offset"] = offset
        tiers = self._tier_of_ops()
        entries: Dict[str, Any] = {}
        rows = []
        for _, _, row, asset, path in pool[offset:][:OBJECT_PAGE]:
            becomes = self._becomes([row], asset or {}, entries)
            name = str(row.get("source_label") or row.get("title") or "")
            rows.append(
                {
                    "key": row["op_id"],
                    "name": glance.short_text(_last_segment(name), 90) or row["op_id"],
                    "type": glance.short_text(str(row.get("title") or ""), 120),
                    "source": (asset or {}).get("source") or row.get("source"),
                    "kind": row.get("kind"),
                    "i": glance.source_icon(
                        (asset or {}).get("source"), (asset or {}).get("source_type")
                    ),
                    "coll": group_key(("", "", row, asset, path)),
                    "decision_source": decision_source(row),
                    "decision_actor": row.get("decision_actor"),
                    "handed": row.get("handed"),
                    "policy": row.get("policy"),
                    "rule": row.get("rule"),
                    "rule_exceptions": row.get("rule_exceptions") or [],
                    "overrides_rule": row.get("overrides_rule"),
                    "overrides_rule_title": row.get("overrides_rule_title"),
                    "becomes": becomes,
                    "cur": [],
                    "tier": tiers.get(row["op_id"]),
                }
            )
        nodes = [
            dict(
                d,
                ws=[
                    dict(
                        w,
                        items=sorted(w["items"].values(), key=lambda i: -i["count"])[
                            :12
                        ],
                    )
                    for w in sorted(d["ws"].values(), key=lambda w: -w["count"])[:12]
                ],
            )
            for d in sorted(domains.values(), key=lambda d: -d["count"])
        ]
        return {
            "params": params,
            "rows": rows,
            "rows_total": len(pool),
            "offset": offset,
            "page": OBJECT_PAGE,
            "total_changes": len(self.rows or []),
            "unmoved": sum(1 for k in assets if not self._ops_by_asset().get(k)),
            "facets": facets,
            "tree": nodes,
        }

    def _primary_row(self, rows: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        return next(
            (r for r in rows if r.get("kind") in self._PRIMARY_KINDS),
            rows[0] if rows else None,
        )

    @staticmethod
    def _decided_by(row: Dict[str, Any]) -> str:
        """Who decided an operation: a policy rule, a person, or the recommendation."""

        source = decision_source(row)
        return "rules" if source in ("your_rules", "profile_rules") else source

    def _object_tree(
        self, by_asset: Dict[str, List[Dict[str, Any]]], assets: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Where the Purview objects land: domain, then workspace, with counts.

        ``of`` maps each primary operation to its (domain, workspace) path so the list
        can filter by a tree node; ``nodes`` is the tree itself.
        """

        from sempy_labs.migration._purview_to_fabric import (
            _destinations as destinations,
        )

        crumbs: Dict[Any, Any] = {}
        of: Dict[str, Any] = {}
        domains: Dict[str, Dict[str, Any]] = {}
        for key, rows in by_asset.items():
            primary = self._primary_row(rows) if key in assets else None
            if primary is None:
                continue
            gid = primary.get("destination_group")
            if gid not in crumbs:
                value = (
                    destinations.entry(self._ctx.decisions, gid)
                    if gid and self._ctx is not None
                    else None
                )
                crumb = (
                    glance.crumb_of_entry(destinations.summarize(value), value)
                    if value
                    else []
                )
                names = [str(c.get("n") or "") for c in crumb if c.get("n")]
                crumbs[gid] = tuple(names[:2])
            path = crumbs[gid] or (
                ("Set up manually",)
                if primary.get("kind") == "guided_landing"
                else ("No Fabric place yet",)
            )
            of[primary["op_id"]] = path
            needs = outcomes.outcome_of_status(primary.get("status")) == "needs"
            dom = domains.setdefault(
                path[0], {"n": path[0], "count": 0, "needs": 0, "ws": {}}
            )
            dom["count"] += 1
            dom["needs"] += needs
            if len(path) > 1:
                ws = dom["ws"].setdefault(
                    path[1], {"n": path[1], "count": 0, "needs": 0}
                )
                ws["count"] += 1
                ws["needs"] += needs
        nodes = [
            dict(d, ws=sorted(d["ws"].values(), key=lambda w: -w["count"])[:12])
            for d in sorted(domains.values(), key=lambda d: -d["count"])
        ]
        return {"of": of, "nodes": nodes}

    def _concept_page(
        self, index: glance.CurationIndex, params: Dict[str, Any]
    ) -> Dict[str, Any]:
        query = str(params.get("query") or "").strip().casefold()
        deferred = self._concept_deferrals()
        change_outcomes = self._change_outcomes()
        domain_ops: Dict[str, Dict[str, Any]] = {}
        for row in self.rows or []:
            if row.get("kind") in ("create_domain", "reuse_domain"):
                for k in self._op_of(row).get("source_keys") or []:
                    domain_ops[k] = row
        pool = []
        for obj in sorted(
            (
                o
                for o in index.by_key.values()
                if o.get("object_type") == "governance_domain"
            ),
            key=lambda o: str(o.get("name") or ""),
        ):
            pool.append(
                ("governance_domain", "Governance domain", "purview_domain", obj)
            )
        for spec in glance.COMING_LATER:
            for obj in index.concept_objects(spec["kind"]):
                pool.append((spec["kind"], spec["one"].capitalize(), spec["icon"], obj))
        kinds: Dict[str, int] = {}
        for p in pool:
            kinds[p[0]] = kinds.get(p[0], 0) + 1
        if params.get("ckind") == "kept":
            # Explore > By concept > Kept for later: every concept Fabric cannot hold yet.
            pool = [p for p in pool if p[0] != "governance_domain"]
        elif params.get("ckind"):
            pool = [p for p in pool if p[0] == params["ckind"]]
        if query:
            pool = [
                p
                for p in pool
                if query in str(p[3].get("name") or p[3].get("object_key")).casefold()
            ]
        offset = min(int(params.get("offset") or 0), max(0, len(pool) - 1))
        offset -= offset % OBJECT_PAGE
        params["offset"] = offset
        rows = []
        for kind, type_label, icon, obj in pool[offset:][:OBJECT_PAGE]:
            config = glance.concept_config(obj)
            if kind == "governance_domain":
                op = domain_ops.get(obj.get("object_key"))
                fabric = (
                    {
                        "i": "fabric_domain",
                        "name": glance.short_text(
                            str(op.get("destination_label") or ""), 60
                        ),
                        "how": (
                            "reuse"
                            if op.get("kind") == "reuse_domain"
                            or (
                                op.get("choice_aspect") == "reuse"
                                and op.get("choice") not in (None, "defer")
                            )
                            else (
                                "exists"
                                if any(
                                    str(c.get("label") or "").startswith(
                                        "Reuse existing"
                                    )
                                    for c in op.get("choices") or []
                                )
                                else "new"
                            )
                        ),
                        "status": op.get("status"),
                        "outcome": change_outcomes.get(op["op_id"])
                        or outcomes.outcome_of_status(op.get("status")),
                        "op": op["op_id"],
                        "tone": "fab",
                        "decision_source": decision_source(op),
                        "decision_actor": op.get("decision_actor"),
                        "policy": op.get("policy"),
                        "rule": op.get("rule"),
                        "overrides_rule": op.get("overrides_rule"),
                        "overrides_rule_title": op.get("overrides_rule_title"),
                    }
                    if op
                    else {
                        "i": "later",
                        "name": "Not planned",
                        "tone": "later",
                        "outcome": "later",
                        "decision_source": "nobody",
                    }
                )
            else:
                # Fabric has no place for these yet: they wait, by a person's or a
                # rule's deferral, or by the tool's own recommendation.
                held = deferred.get(kind) or {}
                actor = (held.get("provenance") or {}).get("actor")
                fabric = {
                    "i": "later",
                    "name": "Kept for later",
                    "tone": "later",
                    "kind": kind,
                    "outcome": "later",
                    "decision_source": (
                        ("you" if held.get("_at") else "profile_rules")
                        if held
                        else "recommendation"
                    ),
                    "decision_actor": actor if held.get("_at") else None,
                    "policy": held.get("policy") if not held.get("_at") else None,
                }
            rows.append(dict(config, kind=kind, type=type_label, i=icon, fabric=fabric))
        return {
            "params": params,
            "rows": rows,
            "rows_total": len(pool),
            "offset": offset,
            "page": OBJECT_PAGE,
            "facets": {"ckind": kinds},
        }

    def _detail_object(self, row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """The object an operation is about: what it becomes, where, and its curation."""

        try:
            index = self._glance_index()
        except Exception:
            index = None
        if index is None:
            return None
        op = self._op_of(row)
        keys = op.get("source_keys") or []
        key = keys[0] if keys else None
        obj = index.by_key.get(key) if key else None
        asset = (self._asset_index() or {}).get(key) or {}
        becomes = self._becomes([row], asset, {})
        values = index.curation(key) if key else {}
        outcomes = {
            code: outcome
            for code, outcome, _, _ in (
                index.outcomes(key, self._carried().get(key, ())) if key else []
            )
        }
        return {
            "key": key,
            "name": glance.short_text(
                str((obj or {}).get("name") or row.get("source_label") or ""), 90
            ),
            "type": " \u00b7 ".join(
                x
                for x in (
                    row.get("source"),
                    glance.asset_kind((obj or {}).get("source_type")) if obj else None,
                )
                if x
            ),
            "i": glance.source_icon(row.get("source"), (obj or {}).get("source_type")),
            "coll": index.collection_name(key) if key else None,
            "qn": glance.short_text(str((obj or {}).get("qualified_name") or ""), 200),
            "becomes": becomes,
            "curation": [
                [
                    code,
                    glance.CURATION_LABEL[code],
                    (values.get(code) or [])[:4],
                    len(values.get(code) or []),
                    outcomes.get(code),
                ]
                for code, _, _ in glance.CURATION
            ],
        }

    # -- actions -------------------------------------------------------------------------
    def concept_defer(self, data: Dict[str, Any]) -> None:
        """Keep a governance concept kind for later (or reopen it): no plan effect."""

        session = self._require_session()
        kind = str(data.get("kind") or "")
        spec = glance.CONCEPT_BY_KIND.get(kind)
        if spec is None:
            self._status("Choose a governance concept to keep for later.", "error")
            return
        value = (
            {
                "status": "deferred",
                "reason": f"{spec['missing']}; kept, ready to migrate later.",
            }
            if data.get("value", True)
            else None
        )
        session.decide_many(
            [(glance.concept_subject(kind), glance.DEFER_ASPECT, value)], replan=False
        )
        self._publish_groups()
        self._status(
            (
                (
                    f"{spec['label']} are kept for later until Fabric supports them. Nothing is "
                    "written to Fabric, and the plan is unchanged."
                )
                if value
                else f"{spec['label']} are open again."
            ),
            "success",
        )


def queues_item_key(row: Dict[str, Any]) -> str:
    from sempy_labs.migration._purview_to_fabric import _queues as queues

    return queues.item_key(row)
