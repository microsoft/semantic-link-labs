"""Creating Fabric connections from the widget (FR-82, AC-82.3 as amended).

The person opens the form where a change needs a connection and none fits; the form
is pre-filled from Purview and sent without its secrets, which arrive separately in a
one-shot comm message (see ``_connection_create.SecretInbox``). A created connection
is chosen for the change that asked for it (a decision by the person), and a receipt
lets Undo delete it while nothing else uses it.
"""

import json
import re
import uuid
from typing import Any, Dict, List, Optional

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._connection_create import (
    GATEWAY_DOCS_URL,
    KINDS,
    MANAGE_URL,
    SHARE_NOTE,
    ConnectionFormError,
    SecretInbox,
    build_payload,
    credential_text,
    error_text,
    form_for,
    kind_of,
)

SECRET_MESSAGE = "pv2fab_secret"
RECEIPT_ASPECT = "connection_receipt"
_GUID = re.compile(r"^[0-9a-fA-F]{8}-([0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}$")


def _receipt_subject(connection_id: str) -> str:
    return f"connection|{connection_id}"


class ConnectionsMixin:
    """Controller actions: ``conn_create_open``, ``conn_create`` and ``conn_delete``."""

    @property
    def secret_inbox(self) -> SecretInbox:
        inbox = self.__dict__.get("_secret_inbox")
        if inbox is None:
            inbox = self.__dict__["_secret_inbox"] = SecretInbox()
        return inbox

    def on_custom_message(
        self, _widget: Any, content: Any, _buffers: Any = None
    ) -> None:
        """The browser's one-shot secret message; kept in memory for one create request."""

        if isinstance(content, dict) and content.get("type") == SECRET_MESSAGE:
            self.secret_inbox.put(content.get("token"), content.get("values"))

    # -- the form ------------------------------------------------------------------
    def _conn_scope(self, data: Dict[str, Any]) -> Dict[str, Any]:
        scope = data.get("scope") if isinstance(data.get("scope"), dict) else {}
        items = [
            {k: i.get(k) for k in ("group", "sub", "count", "digest")}
            for i in (scope.get("items") or [])
            if isinstance(i, dict)
        ][:2000]
        if items:
            return {"items": items}
        if scope.get("op_id"):
            return {"op_id": str(scope["op_id"])}
        return {}

    def _conn_source(self, data: Dict[str, Any]) -> Dict[str, Optional[str]]:
        source, account = data.get("source"), data.get("account")
        if data.get("kind") in KINDS:
            source = KINDS[data["kind"]]["label"]
        op_id = (
            (data.get("scope") or {}).get("op_id")
            if isinstance(data.get("scope"), dict)
            else None
        )
        if not source and op_id:
            row = next((r for r in self.rows if r.get("op_id") == op_id), None) or {}
            label = str(row.get("source_label") or "")
            source, _, account = label.rpartition(" \u00b7 ")
            source = source or label
            qn = str(row.get("source_qn") or "")
            if qn and not account:
                match = re.match(r"^[a-z0-9+.\-]+://([^/]+)", qn, re.I)
                account = match.group(1) if match else None
        return {"source": source or None, "account": account or None}

    def _listed_connections(self) -> List[Dict[str, Any]]:
        rows = list(getattr(self.widget, "connections", None) or [])
        if rows or self.session is None:
            return rows
        lister = getattr(self.session.fabric, "list_connections", None)
        try:
            rows = lister() if callable(lister) else []
        except Exception:
            return []
        self.widget.connections = rows[:300]
        return rows

    def conn_create_open(self, data: Dict[str, Any]) -> None:
        """Open (or refresh) the create form, pre-filled from Purview."""

        session = self._require_session()
        if data.get("close"):
            self.widget.conn_create = {"open": False}
            return
        found = self._conn_source(data)
        connections = self._listed_connections()
        kind = kind_of(found["source"])
        supported = None
        if kind:
            try:
                supported = session.fabric.supported_credential_types(
                    KINDS[kind]["type"]
                )
            except Exception:
                supported = None
        form = form_for(found["source"], found["account"], connections, supported)
        gateways: List[Dict[str, Any]] = []
        try:
            gateways = list(session.fabric.list_gateways() or [])
        except Exception:
            gateways = []
        form.update(
            open=True,
            scope=self._conn_scope(data),
            for_label=str(data.get("label") or "")[:200] or None,
            choose_kind=not found["source"],
            gateways=[
                g for g in gateways if "virtual" in str(g.get("type") or "").lower()
            ][:50],
            on_premises_gateways=sum(
                1 for g in gateways if "virtual" not in str(g.get("type") or "").lower()
            ),
            key_vaults=[
                {"id": c.get("id"), "name": c.get("name")}
                for c in connections
                if "keyvault" in str(c.get("type") or "").replace(" ", "").lower()
            ][:50],
            problem=None,
            # A new value each time, so reopening the same form still notifies the view.
            nonce=uuid.uuid4().hex[:12],
        )
        self.widget.conn_create = form

    def _conn_problem(self, text: str) -> None:
        self.widget.conn_create = dict(
            getattr(self.widget, "conn_create", None) or {}, problem=text, open=True
        )
        self._status(text, "error")

    # -- create ---------------------------------------------------------------------
    def conn_create(self, data: Dict[str, Any]) -> None:
        """Create the connection, test it (Fabric tests on create) and choose it."""

        session = self._require_session()
        secrets = self.secret_inbox.take(data.get("token"))
        spec = data.get("spec") if isinstance(data.get("spec"), dict) else {}
        created: Optional[Dict[str, Any]] = None
        try:
            try:
                payload = build_payload(spec, secrets)
            except ConnectionFormError as exc:
                self._conn_problem(str(exc))
                return
            try:
                created = session.fabric.create_connection(payload)
            except Exception as exc:  # never re-raised: its text may echo the request
                self._conn_problem(error_text(exc, secrets))
                return
        finally:
            payload = None
            secrets.clear()
        cid = str((created or {}).get("id") or "")
        if not _GUID.match(cid):
            self._conn_problem(
                "Fabric did not return the new connection's ID. Choose Refresh "
                "connections to find it."
            )
            return
        kind = KINDS[spec["kind"]]
        receipt = {
            "id": cid,
            "name": created.get("displayName") or spec.get("name"),
            "type": kind["label"],
            "path": (created.get("connectionDetails") or {}).get("path"),
            "network": (
                "Virtual network gateway" if spec.get("network") == "vnet" else "Cloud"
            ),
            "credential": credential_text(spec),
            "created_at": contract.utc_now(),
            "actor": session._actor_name(),
            "for": str(data.get("label") or "")[:200] or None,
            "subjects": {},
        }
        session._event(
            "connection_created",
            {
                "connection_id": cid,
                "summary": f"Created connection {receipt['name']} ({receipt['type']}, "
                f"{receipt['credential']}). Fabric tested it.",
            },
        )
        session.decide_many(
            [(_receipt_subject(cid), RECEIPT_ASPECT, receipt)], replan=False
        )
        self.widget.connections = (
            [
                {
                    "id": cid,
                    "name": receipt["name"],
                    "type": kind["type"],
                    "path": receipt["path"],
                }
            ]
            + [
                c
                for c in (getattr(self.widget, "connections", None) or [])
                if c.get("id") != cid
            ]
        )[:300]
        chosen = self._choose_created(cid, self._conn_scope(data), receipt)
        self.widget.conn_create = {
            "open": False,
            "created": {
                "id": cid,
                "name": receipt["name"],
                "chosen": chosen,
                "share_note": SHARE_NOTE,
                "manage": MANAGE_URL,
            },
        }
        self._publish_history()
        self._status(
            f"Created the connection {receipt['name']}; Fabric tested it."
            + (f" Chosen for {chosen:,} change(s)." if chosen else "")
            + " Others who run the plan need access to it (Manage connections and gateways).",
            "success",
        )

    def _choose_created(
        self, cid: str, scope: Dict[str, Any], receipt: Dict[str, Any]
    ) -> int:
        """Record the new connection as the person's decision for the changes that asked
        for it; the receipt keeps what each decision replaced, for Undo."""

        from sempy_labs.migration._purview_to_fabric._planning import Decisions

        if not scope:
            return 0
        session = self.session
        before = Decisions(session.state, policy=False).subjects("connection")
        try:
            if scope.get("op_id"):
                self._publish_plan(session.decide(scope["op_id"], "connection", cid))
            else:
                self.wl_conns({"items": [dict(i, value=cid) for i in scope["items"]]})
        except Exception as exc:
            self._status(
                f"The connection was created, but it could not be chosen ({type(exc).__name__}). Choose it in the connection box.",
                "warning",
            )
            return 0
        after = Decisions(session.state, policy=False).subjects("connection")
        subjects = {s: before.get(s) for s, v in after.items() if v == cid}
        if subjects:
            session.decide_many(
                [
                    (
                        _receipt_subject(cid),
                        RECEIPT_ASPECT,
                        dict(receipt, subjects=subjects),
                    )
                ],
                replan=False,
            )
        return len(subjects)

    # -- undo -----------------------------------------------------------------------
    def connection_receipts(self) -> List[Dict[str, Any]]:
        from sempy_labs.migration._purview_to_fabric._planning import Decisions

        if self.session is None or self.session.state is None:
            return []
        rows = [
            v
            for v in Decisions(self.session.state, policy=False)
            .subjects(RECEIPT_ASPECT)
            .values()
            if isinstance(v, dict) and v.get("id")
        ]
        rows.sort(key=lambda r: r.get("created_at") or "", reverse=True)
        return [
            {k: v for k, v in r.items() if k != "subjects"}
            | {"chosen": len(r.get("subjects") or {})}
            for r in rows[:50]
        ]

    def conn_delete(self, data: Dict[str, Any]) -> None:
        """Undo: delete a connection this tool created, only while nothing uses it."""

        from sempy_labs.migration._purview_to_fabric._planning import Decisions

        session = self._require_session()
        cid = str(data.get("id") or "")
        decisions = Decisions(session.state, policy=False)
        receipt = decisions.get(_receipt_subject(cid), RECEIPT_ASPECT)
        if not isinstance(receipt, dict) or receipt.get("deleted_at"):
            self._status(
                "Only connections this tool created can be deleted here, once.", "error"
            )
            return
        ours = receipt.get("subjects") or {}
        using = [s for s, v in decisions.subjects("connection").items() if v == cid]
        others = [s for s in using if s not in ours]
        applied = [
            t
            for t in session.state.records("tasks")
            if t.get("status") == contract.APPLIED
            and not t.get("reversed_by")
            and cid in json.dumps(t, default=str)
        ]
        if others or applied:
            self._status(
                f"{receipt.get('name')} is in use ({len(others):,} other decision(s), "
                f"{len(applied):,} applied change(s)), so it was not deleted.",
                "error",
            )
            return
        try:
            session.fabric.delete_connection(cid)
        except Exception as exc:
            if getattr(exc, "kind", None) != "not_found":
                self._status(
                    error_text(exc, None).replace("created", "deleted"), "error"
                )
                return
        restore = [
            (s, "connection", ours[s] if ours[s] is not None else {"use_policy": True})
            for s in using
        ]
        session._event(
            "connection_deleted",
            {
                "connection_id": cid,
                "summary": f"Deleted connection {receipt.get('name')} (Undo).",
            },
        )
        session.decide_many(
            [
                (
                    _receipt_subject(cid),
                    RECEIPT_ASPECT,
                    dict(receipt, deleted_at=contract.utc_now()),
                )
            ],
            replan=False,
        )
        if restore:
            self._publish_plan(session.decide_many(restore))
        self.widget.connections = [
            c
            for c in (getattr(self.widget, "connections", None) or [])
            if c.get("id") != cid
        ]
        self._publish_history()
        self._status(
            f"Deleted {receipt.get('name')}"
            + (
                f"; {len(restore):,} change(s) are back to their earlier connection decision"
                if restore
                else ""
            )
            + ".",
            "success",
        )


__all__ = ["ConnectionsMixin", "SECRET_MESSAGE", "GATEWAY_DOCS_URL"]
