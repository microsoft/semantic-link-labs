"""Multi-actor delegation scenarios over one shared, offline lab (FR-44..FR-48, FR-14, FR-30).

The personas mirror the live lab users:

* ``adi`` - tenant administrator with Purview access but no Fabric destination
  write rights. Inventories, plans and assigns the work.
* ``ren`` - contributor on the Sales EMEA workspace, no Purview access. Runs
  his assigned item work from the saved state.
* ``domain-admin`` (and a second domain administrator, ``dana``) - can do
  Fabric domain operations only; no Purview access.
* ``viewer`` - may read the shared state but not update it, and has no Fabric
  write rights; every change must end as an explained block, never a crash.

``fakes.FakeFabric`` has one actor and no per-actor write rights, so
:class:`ActorFabric` below gives each persona its own view of one shared toy
tenant: writes outside the persona's grants are denied by the "service" with a
403, and every successful write is recorded with the actor who made it (NFR-03).
:class:`StoreView` gives a persona its own access to the shared state store
(read-only for the viewer, or a delayed read to interleave two actors).
"""

from sempy_labs.migration._purview_to_fabric._contract import identity_key
import threading

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._delegation import VISIBILITY_NOTICE
from sempy_labs.migration._purview_to_fabric._engine import MigrationBlockedError
from sempy_labs.migration._purview_to_fabric._state import (
    LeaseUnavailableError,
    MemoryStateStore,
    StateStore,
)
from tests.purview_to_fabric import fakes

ADI = "adi@contoso.com"
REN = "ren@contoso.com"
DOMAIN_ADMIN = "domain-admin@contoso.com"
DANA = "dana@contoso.com"
VIEWER = "viewer@contoso.com"

LH = f"{fakes.WS_SALES}/{fakes.ITEM_LH}"
SALES = f"domain|unified_catalog:governance_domain:{fakes.DOMAIN_SALES}"
EMEA = f"domain|unified_catalog:governance_domain:{fakes.DOMAIN_EMEA}"
FINANCE = f"domain|unified_catalog:governance_domain:{fakes.DOMAIN_FIN}"
WS = f"workspace_domain|{fakes.WS_SALES}"
DESC = f"item_description|{LH}"
ITEM_TAGS = f"item_tags|{LH}"
ITEM_LABEL = f"item_label|{LH}"
TAG = "tag|finance-certified"
TAG_PII = "tag|pii"
DOMAIN_WORK = [SALES, EMEA, WS]
ITEM_WORK = [DESC, ITEM_TAGS]

DOMAIN_WRITES = {
    "create_domain",
    "update_domain_description",
    "assign_workspace_domain",
    "unassign_workspace_domain",
    "delete_domain",
}
# Item writes also need a role on the item's workspace (first argument).
ITEM_WRITES = {"set_item_description", "apply_tags", "unapply_tags", "create_shortcut"}
TENANT_WRITES = {"create_tag", "delete_tag", "set_label"}
OTHER_WRITES = {
    "create_mirrored_database",
    "update_mirror_definition",
    "start_mirroring",
    "stop_mirroring",
    "delete_mirrored_database",
    "delete_shortcut",
}
ALL_WRITES = DOMAIN_WRITES | ITEM_WRITES | TENANT_WRITES | OTHER_WRITES


class ActorFabric(fakes.FakeFabric):
    """One persona's view of a shared :class:`fakes.FakeFabric` tenant.

    Reads and writes go to the shared tenant, so what one actor creates is seen
    by the others. A write the persona is not granted is denied by the
    "service" (``FabricOperationError('denied', 403)``) before anything changes.
    """

    _OWN = (
        "_shared",
        "_actor",
        "admin",
        "grants",
        "contributor_on",
        "denied_calls",
        "after_write",
    )

    def __init__(self, shared, actor, grants=(), admin=False, contributor_on=()):
        object.__setattr__(self, "_shared", shared)
        object.__setattr__(self, "_actor", actor)
        object.__setattr__(self, "admin", admin)
        object.__setattr__(self, "grants", set(grants))
        object.__setattr__(self, "contributor_on", set(contributor_on))
        object.__setattr__(self, "denied_calls", [])
        object.__setattr__(self, "after_write", None)

    def __getattr__(self, name):
        return getattr(self._shared, name)

    def __setattr__(self, name, value):
        if name in self._OWN:
            object.__setattr__(self, name, value)
        else:
            setattr(self._shared, name, value)

    def actor(self):
        return {
            "tenant_id": self._shared._tenant,
            "object_id": f"oid-{self._actor.split('@')[0]}",
            "name": self._actor,
        }

    def revoke(self):
        self.grants = set()

    def _authorize(self, method, args):
        allowed = method in self.grants
        if allowed and method in ITEM_WRITES:
            allowed = bool(args) and args[0] in self.contributor_on
        if not allowed:
            self.denied_calls.append(method)
            raise fakes.fabric_error("denied", 403)


def _gated(method):
    def write(self, *args, **kwargs):
        self._authorize(method, args)
        # Every authorized write that reached the tenant, whatever its response.
        self._shared.ledger.append((self._actor, method, args[:2]))
        result = getattr(fakes.FakeFabric, method)(self, *args, **kwargs)
        if self.after_write is not None:
            self.after_write(method)
        return result

    write.__name__ = method
    return write


for _method in ALL_WRITES:
    setattr(ActorFabric, _method, _gated(_method))


class StoreView(StateStore):
    """One persona's access to a shared state store.

    ``writable=False`` models storage permissions that allow reading but not
    updating the shared state (the viewer). ``before_load`` runs once inside the
    next ``load`` after the stored copy was read: another actor saving at that
    moment makes this session act on a stale read (a real race, AC-48.2).
    """

    def __init__(self, shared, writable=True):
        self.shared = shared
        self.writable = writable
        self.before_load = None
        self.description = shared.description

    def _deny(self):
        raise PermissionError(
            "403 This request is not authorized to perform this operation"
        )

    def list_migrations(self):
        return self.shared.list_migrations()

    def load(self, migration_id):
        state = self.shared.load(migration_id)
        hook, self.before_load = self.before_load, None
        if hook is not None:
            hook()
        return state

    def latest_record(self, migration_id, collection, record_id):
        return self.shared.latest_record(migration_id, collection, record_id)

    def save(self, state):
        if not self.writable:
            self._deny()
        self.shared.save(state)

    def claim(self, migration_id, op_id, owner, actor, ttl_seconds=900):
        if not self.writable:
            raise LeaseUnavailableError(
                "The lease table cannot be updated with your access."
            )
        return self.shared.claim(migration_id, op_id, owner, actor, ttl_seconds)

    def release(self, migration_id, op_id, owner):
        self.shared.release(migration_id, op_id, owner)

    def leases(self, migration_id):
        return self.shared.leases(migration_id)


PERSONAS = {
    ADI: {"purview": True, "admin": False, "grants": ()},
    REN: {
        "purview": False,
        "admin": False,
        "grants": ITEM_WRITES,
        "contributor_on": (fakes.WS_SALES,),
    },
    DOMAIN_ADMIN: {"purview": False, "admin": True, "grants": DOMAIN_WRITES},
    DANA: {"purview": False, "admin": True, "grants": DOMAIN_WRITES},
    VIEWER: {"purview": False, "admin": False, "grants": (), "writable": False},
}


class Lab:
    """One shared state store and Fabric tenant; each persona gets its own session."""

    def __init__(self):
        self.store = MemoryStateStore()
        self.tenant = fakes.FakeFabric()
        self.tenant.ledger = []

    def session(self, actor, preflight=True, store=None):
        persona = PERSONAS[actor]
        fabric = ActorFabric(
            self.tenant,
            actor,
            grants=persona["grants"],
            admin=persona["admin"],
            contributor_on=persona.get("contributor_on", ()),
        )
        store = store or StoreView(self.store, writable=persona.get("writable", True))
        token = fakes.FakeTokenProvider(name=actor, fail=not persona["purview"])
        session, http = fakes.make_session(
            store=store, fabric=fabric, token=token, fabric_assets=True
        )
        connection = session.connect()
        assert not connection["blocked"], connection["message"]
        if preflight:
            session.preflight()
        return session, fabric, http

    def adi_plans(self):
        """Adi inventories Purview and organizes the work; Adi cannot write to Fabric."""

        adi, fabric, http = self.session(ADI)
        adi.inventory()
        adi.assign(DOMAIN_WORK, actor=DOMAIN_ADMIN, reason="Domain administrator")
        adi.assign(ITEM_WORK, actor=REN, scope=fakes.WS_SALES)
        return adi, fabric, http

    def created_domains(self):
        return [w[2][0] for w in self.tenant.ledger if w[1] == "create_domain"]

    def writes_by(self, actor):
        return [w[1] for w in self.tenant.ledger if w[0] == actor]

    def document(self, session):
        return self.store.documents[session.state.migration["migration_id"]]


def _ops(session):
    return {op["op_id"]: op for op in session.plan()["operations"]}


def _rows(view):
    return {row["op_id"]: row for row in view["operations"]}


def _ready(session, op_ids):
    ops = _ops(session)
    return [op_id for op_id in op_ids if ops[op_id]["status"] == "ready"]


def _outcomes(session, op_id):
    task = session.state.get("tasks", op_id) or {}
    return [(o["status"], o.get("actor")) for o in task.get("outcomes") or []]


def _assert_no_write_outside_grants(lab):
    """NFR-03: zero successful writes outside the writing actor's permissions."""

    for actor, method, args in lab.tenant.ledger:
        persona = PERSONAS[actor]
        assert method in persona["grants"], (actor, method)
        if method in ITEM_WRITES:
            assert args[0] in persona.get("contributor_on", ()), (actor, method, args)


# Scenario 1 ---------------------------------------------------------------------------------------
def test_adi_plans_domain_admin_and_ren_each_execute_only_their_permitted_subset():
    """FR-44, FR-45, FR-46 (AC-46.1, AC-46.2), FR-30 (AC-30.1, AC-30.3), NFR-03."""

    lab = Lab()
    adi, adi_fabric, adi_http = lab.adi_plans()

    # Adi's preflight shows he cannot create domains; that work stays for someone who can.
    ops = _ops(adi)
    for op_id in (SALES, EMEA, TAG, ITEM_LABEL):
        assert ops[op_id]["status"] == "blocked"
        assert "Your identity cannot do this" in " ".join(ops[op_id]["blockers"])
    # Adi approves what looks ready to him; the service denies his write (AC-46.2).
    adi.approve()
    summary = adi.execute()
    assert DESC in summary["pending"] and summary["applied"] == []
    # The workspace move waits for the Sales domain he cannot create (AC-44.2).
    assert _ops(adi)[WS]["status"] == "blocked"
    assert "Waiting for its prerequisite" in " ".join(_ops(adi)[WS]["blockers"])
    assert adi_fabric.denied_calls == ["set_item_description"]
    assert lab.tenant.ledger == []
    assert _outcomes(adi, DESC)[-1] == (contract.PENDING, ADI)
    detail = adi.state.get("tasks", DESC)["outcomes"][-1]["detail"]
    assert "Permission denied (403)" in detail and "No other identity is used" in detail

    # The domain administrator opens the saved state without Purview access.
    admin, admin_fabric, admin_http = lab.session(DOMAIN_ADMIN)
    assert admin.connection["source_access"]["available"] is False
    mine = admin.work_view(mine=True)
    assert set(_rows(mine)) == set(DOMAIN_WORK)
    assert mine["source_freshness"]["verified"] is False
    assert mine["source_freshness"]["inventoried_by"] == ADI
    # Adi's approval does not carry over: the domain admin approves his own subset.
    assert admin.approved_operations(current_session=True) == {}
    assert set(DOMAIN_WORK) & set(admin.execute()["not_approved"])
    assert lab.tenant.ledger == []
    admin.approve(_ready(admin, DOMAIN_WORK))
    summary = admin.execute()
    assert set(summary["applied"]) == set(DOMAIN_WORK)
    assert sorted(lab.created_domains()) == ["Sales", "Sales EMEA"]
    assert admin_fabric.denied_calls == [] and admin_http.calls == []

    # Ren works his scope from saved state: domains are reused, not re-imported (AC-30.1).
    ren, ren_fabric, ren_http = lab.session(REN)
    view = ren.work_view(scope=fakes.WS_SALES)
    assert set(ITEM_WORK) <= set(_rows(view))
    assert SALES not in _rows(view)
    assert view["notice"] == VISIBILITY_NOTICE
    ren_ops = _ops(ren)
    # Tenant-level work stays blocked for Ren and cannot be approved by him (AC-30.3).
    for op_id in (TAG, ITEM_LABEL):
        assert ren_ops[op_id]["status"] == "blocked"
        with pytest.raises(MigrationBlockedError, match="Only ready"):
            ren.approve([op_id])
    assert ren_ops[SALES]["status"] == "applied"
    # The tags his tag work needs are tenant tags only a Fabric administrator can create.
    assert ren_ops[ITEM_TAGS]["status"] == "blocked"
    assert "Waiting for its prerequisite" in " ".join(ren_ops[ITEM_TAGS]["blockers"])
    ren.approve([DESC])
    summary = ren.execute()
    assert summary["applied"] == [DESC]
    assert ren_http.calls == [] and ren_fabric.denied_calls == []
    assert lab.created_domains() == ["Sales", "Sales EMEA"]  # nothing repeated

    # The shared history attributes each outcome to the actor who produced it.
    adi.connect()
    assert (contract.PENDING, ADI) in _outcomes(adi, DESC)
    assert _outcomes(adi, DESC)[-1] == (contract.APPLIED, REN)
    assert _outcomes(adi, SALES)[-1] == (contract.APPLIED, DOMAIN_ADMIN)
    assert lab.writes_by(ADI) == []
    assert adi_http.mutating_calls() == []
    _assert_no_write_outside_grants(lab)


# Scenario 2 ---------------------------------------------------------------------------------------
def test_ren_takes_domain_work_he_cannot_do_and_the_domain_admin_completes_it():
    """AC-46.2, AC-30.3, AC-44.4, NFR-03: an assignment or approval grants no access."""

    lab = Lab()
    adi, *_ = lab.adi_plans()
    adi.assign([SALES], actor=REN, reason="Ren volunteered")
    # Ren never ran a preflight, so nothing warns him before the service decides.
    ren, ren_fabric, _ = lab.session(REN, preflight=False)
    assert _ops(ren)[SALES]["status"] == "ready"
    assert SALES in _rows(ren.work_view(mine=True))
    ren.approve([SALES, EMEA, WS])
    summary = ren.execute()
    assert summary["pending"] == [SALES]
    assert set(summary["blocked"]) == {EMEA, WS}
    assert ren_fabric.denied_calls == ["create_domain"]  # dependents never attempted
    assert lab.tenant.ledger == []
    for op_id in (EMEA, WS):
        assert "Waiting for" in ren.state.get("tasks", op_id)["outcomes"][-1]["detail"]

    # Adi hands it to the domain administrator, who approves and runs it.
    adi.assign([SALES], actor=DOMAIN_ADMIN, reason="Needs domain rights")
    admin, admin_fabric, _ = lab.session(DOMAIN_ADMIN)
    rows = _rows(admin.work_view(mine=True))
    assert set(rows) == set(DOMAIN_WORK)
    assert rows[SALES]["outcome"]["status"] == contract.PENDING
    assert rows[SALES]["outcome"]["actor"] == REN
    admin.approve(_ready(admin, DOMAIN_WORK))
    assert set(admin.execute()["applied"]) == set(DOMAIN_WORK)
    assert sorted(lab.created_domains()) == ["Sales", "Sales EMEA"]

    # Ren reopens: the work shows completed by the domain admin, and his own stale
    # approval runs nothing further.
    ren.connect()
    assert _ops(ren)[SALES]["status"] == "applied"
    ren.execute()
    assert ren_fabric.denied_calls == ["create_domain"]
    assert _outcomes(ren, SALES) == [
        (contract.UNCERTAIN, REN),
        (contract.PENDING, REN),
        (contract.UNCERTAIN, DOMAIN_ADMIN),
        (contract.APPLIED, DOMAIN_ADMIN),
    ]
    history = [h["value"] for h in _ops(ren)[SALES]["assignment_history"]]
    assert history[-2:] == [
        {"actor": REN, "scope": None},
        {"actor": DOMAIN_ADMIN, "scope": None},
    ]
    _assert_no_write_outside_grants(lab)


# Scenario 3 ---------------------------------------------------------------------------------------
def test_viewer_reads_the_shared_state_but_every_change_ends_as_an_explained_block():
    """AC-47.2, AC-47.3, AC-45.4, NFR-03: read access only; read-only outcome, not a crash."""

    lab = Lab()
    adi, *_ = lab.adi_plans()
    admin, *_ = lab.session(DOMAIN_ADMIN)
    admin.approve([SALES])
    admin.execute()
    document = repr(lab.document(admin))
    ledger = list(lab.tenant.ledger)

    viewer, viewer_fabric, viewer_http = lab.session(VIEWER, preflight=False)
    connection = viewer.connection
    assert not connection["blocked"] and connection["read_only"]
    assert "may not allow updates" in connection["read_only"]

    # Everything is readable: plan, outcomes, every actor's work and readiness.
    ops = _ops(viewer)
    assert ops[SALES]["status"] == "applied" and ops[EMEA]["status"] == "ready"
    assert set(_rows(viewer.work_view(actor=DOMAIN_ADMIN))) == set(DOMAIN_WORK)
    assert set(ITEM_WORK) <= set(_rows(viewer.work_view(actor=REN)))
    assert "not access control" in viewer.work_view(mine=True)["notice"]
    readiness = viewer.retirement_readiness()
    assert readiness["outstanding_by_assignee"][DOMAIN_ADMIN] >= 1
    assert "not approval to retire Purview" in viewer.readiness_markdown()
    assert viewer.approved_operations() == {}

    # No change can be recorded, approved or executed; each says why.
    attempts = [
        lambda: viewer.decide(EMEA, "value", "Viewer edit"),
        lambda: viewer.assign([EMEA], actor=VIEWER),
        lambda: viewer.set_wave([EMEA], "Wave 1"),
        lambda: viewer.set_priority([EMEA], "high"),
        lambda: viewer.record_continuity("labels", "confirmed"),
        lambda: viewer.approve([EMEA]),
        lambda: viewer.approve(),
        lambda: viewer.execute(),
        lambda: viewer.approve_undo(),
        lambda: viewer.execute_undo(),
    ]
    # Reviewing what an undo would do is still possible; approving it is not.
    undo = viewer.plan_undo([SALES])
    assert any(op.get("reverses") == SALES for op in undo["operations"])
    for attempt in attempts:
        with pytest.raises(MigrationBlockedError, match="may not allow updates"):
            attempt()
    viewer.pause()

    # The shared state, the leases and the tenant are untouched by the viewer.
    assert repr(lab.document(admin)) == document
    assert lab.store.leases(admin.state.migration["migration_id"]) == []
    assert lab.tenant.ledger == ledger and viewer_fabric.denied_calls == []
    assert viewer_http.calls == []
    # The domain admin keeps working on the same state meanwhile.
    admin.approve([EMEA])
    assert admin.execute()["applied"] == [EMEA]


@pytest.mark.parametrize(
    "step",
    [
        "preflight",
        "cancel",
    ],
)
def test_viewer_preflight_and_cancel_end_as_blocks_not_storage_errors(step):
    """AC-47.3: a read-only actor checking permissions or cancelling gets an explained outcome."""

    lab = Lab()
    lab.adi_plans()
    viewer, *_ = lab.session(VIEWER, preflight=False)
    ledger = list(lab.tenant.ledger)
    try:
        getattr(viewer, step)()
    except MigrationBlockedError as exc:
        assert "may not allow updates" in str(exc)
    assert lab.tenant.ledger == ledger


# Scenario 4 ---------------------------------------------------------------------------------------
def test_destination_access_revoked_mid_run_keeps_work_pending_and_resumes_after_restore():
    """AC-46.3, FR-30, FR-17, NFR-03: denied work is not retried blindly or borrowed."""

    lab = Lab()
    adi, *_ = lab.adi_plans()
    adi.decide(FINANCE, "value", "Finance (Purview)")  # a distinct new domain
    adi.assign([FINANCE], actor=DOMAIN_ADMIN)
    admin, admin_fabric, _ = lab.session(DOMAIN_ADMIN)
    work = [FINANCE] + DOMAIN_WORK
    assert _ready(admin, work) == work
    admin.approve(work)

    # The domain role is removed right after the first write of the run.
    admin_fabric.after_write = lambda method: admin_fabric.revoke()
    summary = admin.execute()
    assert summary["applied"] == [FINANCE]
    assert summary["pending"] == [SALES]
    assert set(summary["blocked"]) == {EMEA, WS}
    assert lab.created_domains() == ["Finance (Purview)"]
    assert admin_fabric.denied_calls == ["create_domain"]  # one attempt, no retry loop
    task = admin.state.get("tasks", SALES)
    assert task["status"] == contract.PENDING
    assert "Permission denied (403)" in task["outcomes"][-1]["detail"]
    for op_id in (EMEA, WS):
        detail = admin.state.get("tasks", op_id)["outcomes"][-1]["detail"]
        assert detail.startswith("Waiting for 'Domain 'Sales'' (pending)")

    # Still revoked: a rerun repeats nothing that completed and dependents still wait.
    # Only the explicitly rerun, still-approved write is attempted again, once, and the
    # service denies it again; no other identity is tried.
    summary = admin.execute()
    assert FINANCE in summary["verified"] and summary["applied"] == []
    assert summary["pending"] == [SALES] and set(summary["blocked"]) == {EMEA, WS}
    assert admin_fabric.denied_calls == ["create_domain", "create_domain"]
    assert lab.created_domains() == ["Finance (Purview)"]
    # The pending work stays visible and available for an authorized handoff.
    row = _rows(admin.work_view(mine=True))[SALES]
    assert row["status"] == "ready" and row["outcome"]["status"] == contract.PENDING

    # Access is restored; the domain admin resumes in a new notebook session.
    admin_fabric.after_write = None
    resumed, resumed_fabric, _ = lab.session(DOMAIN_ADMIN)
    assert resumed.approved_operations(current_session=True) == {}
    assert resumed.execute()["applied"] == []
    resumed.approve(_ready(resumed, work))
    summary = resumed.execute()
    assert set(summary["applied"]) == set(DOMAIN_WORK)
    assert FINANCE in summary["verified"]
    assert sorted(lab.created_domains()) == ["Finance (Purview)", "Sales", "Sales EMEA"]
    assert resumed_fabric.denied_calls == []
    statuses = [status for status, _ in _outcomes(resumed, SALES)]
    assert contract.PENDING in statuses and statuses[-1] == contract.APPLIED
    _assert_no_write_outside_grants(lab)


# Scenario 5 ---------------------------------------------------------------------------------------
def _forge_approval(lab, session, actor, op_ids, copy_session_from=None):
    """Write an approval record straight into the shared store, bypassing the notebook."""

    plan = session.plan()
    fingerprints = {
        op["op_id"]: op["fingerprint"]
        for op in plan["operations"]
        if op["op_id"] in op_ids
    }
    forged = contract.make_approval(
        session.state.migration["migration_id"], plan, fingerprints, actor
    )
    if copy_session_from is not None:
        forged["session_id"] = copy_session_from.session_id
    lab.document(session)["approvals"].append(forged)
    return forged


def _tamper(records, match, change):
    for record in records:
        if match(record):
            change(record)
            record["revision"] = int(record.get("revision", 1)) + 1


def test_forged_approvals_and_tampered_plans_in_the_store_never_authorize_writes():
    """AC-36.3, AC-46.4, AC-46.5, NFR-03."""

    lab = Lab()
    adi, *_ = lab.adi_plans()
    admin, admin_fabric, _ = lab.session(DOMAIN_ADMIN)
    admin.approve([SALES])  # the only real approval

    # Someone with write access to the state storage edits it directly:
    # forged approvals in the domain admin's name (one even copies his live
    # session ID) and a plan record pointing the work at another workspace.
    _forge_approval(lab, admin, DOMAIN_ADMIN, DOMAIN_WORK + [ITEM_LABEL])
    _forge_approval(lab, admin, DOMAIN_ADMIN, [EMEA, WS], copy_session_from=admin)

    def redirect(plan):
        for op in plan.get("operations") or []:
            if op["op_id"] == WS:
                op["destination"]["workspace_id"] = fakes.WORKSPACE_ID
            if op["op_id"] == SALES:
                op["destination"]["name"] = "Tampered"

    rows = lab.document(admin)["plan_operations"]
    assert any(r["op_id"] in (WS, SALES) for r in rows)
    _tamper(rows, lambda r: True, lambda r: redirect({"operations": [r["operation"]]}))

    # The live session adopts the edited records but runs only what it approved.
    summary = admin.execute()
    assert summary["applied"] == [SALES]
    assert lab.created_domains() == ["Sales"]
    assert set(summary["not_approved"]) >= {EMEA, WS}
    assert not [w for w in lab.tenant.ledger if w[1] == "assign_workspace_domain"]
    # The forged records are visible for audit, attributed to the claimed actor only.
    assert EMEA in admin.approved_operations()
    assert EMEA not in admin.approved_operations(current_session=True)

    # A forged decision changes the work under the domain admin's real approval.
    admin.approve([EMEA])
    forged = contract.make_decision(
        admin.state.migration["migration_id"],
        None,
        EMEA,
        "value",
        {"value": "Exfiltrate"},
        ADI,
    )
    forged["based_on"] = None
    lab.document(admin)["decisions"].append(forged)
    summary = admin.execute()
    assert EMEA in summary["blocked"]
    assert "Changed since approval" in (
        admin.state.get("tasks", EMEA)["outcomes"][-1]["detail"]
    )
    assert lab.created_domains() == ["Sales"]

    # A new session rebuilds the plan from validated state; the stored plan
    # record never decides the target (AC-36.3).
    fresh, *_ = lab.session(DOMAIN_ADMIN)
    assert fresh.approved_operations(current_session=True) == {}
    assert fresh.execute()["applied"] == []
    ws_op = _ops(fresh)[WS]
    assert ws_op["destination"]["workspace_id"] == fakes.WS_SALES
    fresh.approve([WS])
    assert fresh.execute()["applied"] == [WS]
    assert lab.tenant.workspace_domain[fakes.WORKSPACE_ID] is None
    assert lab.tenant.workspace_domain[fakes.WS_SALES] is not None

    # A migration record edited to claim another tenant blocks any new session.
    _tamper(
        lab.document(admin)["migration"],
        lambda m: True,
        lambda m: m.update(tenant_id=fakes.OTHER_TENANT),
    )
    blocked, _ = fakes.make_session(
        store=StoreView(lab.store),
        fabric=ActorFabric(lab.tenant, DOMAIN_ADMIN, DOMAIN_WRITES, admin=True),
        token=fakes.FakeTokenProvider(name=DOMAIN_ADMIN, fail=True),
        fabric_assets=True,
    )
    connection = blocked.connect()
    assert (
        connection["blocked"]
        and identity_key(fakes.OTHER_TENANT) in connection["message"]
    )
    with pytest.raises(MigrationBlockedError):
        blocked.execute()
    assert admin_fabric.denied_calls == []
    _assert_no_write_outside_grants(lab)


# Scenario 6 ---------------------------------------------------------------------------------------
def test_two_actors_executing_the_same_approved_domain_create_it_once():
    """AC-14.1, AC-14.2, AC-48.3, FR-14: leases make concurrent execution run once."""

    lab = Lab()
    lab.adi_plans()
    admin, admin_fabric, _ = lab.session(DOMAIN_ADMIN)
    dana, dana_fabric, _ = lab.session(DANA)
    admin.approve([SALES, EMEA])
    dana.approve([SALES, EMEA])
    # The domain admin also has a second notebook open on the same migration.
    morgan, *_ = lab.session(DOMAIN_ADMIN)
    morgan.approve([SALES, EMEA])

    observed = {}

    def while_sales_is_in_flight():
        observed["dana"] = dana.execute()
        observed["morgan"] = morgan.execute()

    lab.tenant.fail["create_domain"] = [while_sales_is_in_flight]
    first = admin.execute()

    # While the domain admin held the lease, the others did not write.
    for name in ("dana", "morgan"):
        summary = observed[name]
        assert summary["applied"] == []
        assert {"op_id": SALES, "actor": DOMAIN_ADMIN} in summary["other_session"]
    # The same actor in another session is told about the competing session.
    assert any(
        lease["op_id"] == SALES and lease["owner"] == admin.session_id
        for lease in observed["morgan"]["conflicting_sessions"]
    )
    assert observed["dana"]["conflicting_sessions"] == []
    assert set(first["applied"]) == {SALES, EMEA}
    assert sorted(lab.created_domains()) == ["Sales", "Sales EMEA"]

    # Afterwards both see the reconciled outcome, and nothing runs twice.
    for session in (dana, morgan):
        summary = session.execute()
        assert summary["applied"] == []
        assert {SALES, EMEA} <= set(summary["verified"])
        assert _outcomes(session, SALES)[-1] == (contract.APPLIED, DOMAIN_ADMIN)
    assert sorted(lab.created_domains()) == ["Sales", "Sales EMEA"]
    assert dana_fabric.denied_calls == [] and admin_fabric.denied_calls == []
    assert lab.store.leases(admin.state.migration["migration_id"]) == []


def test_concurrent_threads_racing_on_the_same_operations_write_each_once():
    """AC-14.1, AC-48.3: real threads, one shared store; every interleaving writes once."""

    for _ in range(5):
        lab = Lab()
        lab.adi_plans()
        sessions = [lab.session(DOMAIN_ADMIN)[0], lab.session(DANA)[0]]
        for session in sessions:
            session.approve(DOMAIN_WORK)
        start = threading.Barrier(len(sessions))
        results, errors = [], []

        def run(session):
            try:
                start.wait(timeout=10)
                results.append(session.execute())
                results.append(session.execute())
            except Exception as exc:  # pragma: no cover - surfaced below
                errors.append(exc)

        threads = [threading.Thread(target=run, args=(s,)) for s in sessions]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=20)
        assert not errors and all(not t.is_alive() for t in threads)
        assert sorted(lab.created_domains()) == ["Sales", "Sales EMEA"]
        assigned = [w for w in lab.tenant.ledger if w[1] == "assign_workspace_domain"]
        assert len(assigned) == 1
        applied = [op for summary in results for op in summary["applied"]]
        assert sorted(applied) == sorted(DOMAIN_WORK)


def test_an_uncertain_write_is_reconciled_by_the_next_actor_before_any_retry():
    """AC-48.4, FR-17, FR-30: the write landed but its response was lost."""

    lab = Lab()
    lab.adi_plans()
    admin, *_ = lab.session(DOMAIN_ADMIN)
    admin.approve([SALES, EMEA])
    lab.tenant.fail["create_domain_after"] = [fakes.fabric_error("uncertain")]
    summary = admin.execute()
    assert summary["uncertain"] == [SALES] and EMEA in summary["blocked"]
    assert lab.created_domains() == ["Sales"]
    landed = [d["displayName"] for d in lab.tenant.domains]
    assert landed.count("Sales") == 1

    # Dana resumes without approving the retry: reading Fabric settles it.
    dana, dana_fabric, _ = lab.session(DANA)
    assert dana.state.get("tasks", SALES)["status"] == contract.UNCERTAIN
    summary = dana.execute()
    assert SALES in summary["applied"]
    assert lab.created_domains() == ["Sales"]  # reconciled by reading, nothing written
    assert "Reconciled" in dana.state.get("tasks", SALES)["outcomes"][-1]["detail"]
    dana.approve([EMEA])
    assert dana.execute()["applied"] == [EMEA]
    assert lab.created_domains() == ["Sales", "Sales EMEA"]
    assert lab.writes_by(DANA) == ["create_domain"]


# Scenario 7 ---------------------------------------------------------------------------------------
def test_two_actors_renaming_the_same_domain_from_the_same_base_wait_for_reconciliation():
    """AC-48.1, AC-48.2: neither change is overwritten; execution waits until reconciled."""

    lab = Lab()
    adi, *_ = lab.adi_plans()
    admin_store = StoreView(lab.store)
    admin, *_ = lab.session(DOMAIN_ADMIN, store=admin_store)
    ren, *_ = lab.session(REN)
    admin.approve(_ready(admin, DOMAIN_WORK))

    # The domain admin reads the state; before his change is saved, Adi saves his.
    admin_store.before_load = lambda: adi.decide(SALES, "value", "Sales & Marketing")
    admin.decide(SALES, "value", "Sales (EMEA + US)")
    # Ren edits an independent task at the same time.
    ren.decide(DESC, "value", "Curated sales lakehouse")

    for session in (adi, admin, ren):
        session.connect()
        op = _ops(session)[SALES]
        assert op["status"] == "needs_decision"
        assert "Conflicting changes to 'value'" in " ".join(op["blockers"])
    decisions = {
        (d["destination"]["value"], d["provenance"]["actor"])
        for d in adi.state.records("decisions")
        if d["source_key"] in (SALES, DESC) and d["choice"] == "value"
    }
    assert {
        ("Sales & Marketing", ADI),
        ("Sales (EMEA + US)", DOMAIN_ADMIN),
        ("Curated sales lakehouse", REN),
    } <= decisions
    assert _ops(adi)[DESC]["status"] == "ready"  # the independent edit is unaffected

    # Execution waits: the earlier approval no longer matches and nothing is created.
    summary = admin.execute()
    assert summary["applied"] == [] and lab.created_domains() == []
    assert SALES not in admin.approve()["operations"]

    # Adi reconciles from the latest state; the domain admin reviews and approves again.
    adi.decide(SALES, "value", "Sales (EMEA + US)", reason="Agreed with domain admin")
    admin.connect()
    assert _ops(admin)[SALES]["status"] == "ready"
    admin.approve(_ready(admin, DOMAIN_WORK))
    assert set(admin.execute()["applied"]) == set(DOMAIN_WORK)
    assert sorted(lab.created_domains()) == ["Sales (EMEA + US)", "Sales EMEA"]
    assert admin.execute()["applied"] == []
    assert sorted(lab.created_domains()) == ["Sales (EMEA + US)", "Sales EMEA"]


# Scenario 8 ---------------------------------------------------------------------------------------
def test_reassignment_moves_remaining_work_and_unassigned_work_stays_visible():
    """AC-44.2, AC-44.3, AC-44.4, AC-45.4, FR-51: work is never lost between actors."""

    lab = Lab()
    adi, *_ = lab.adi_plans()
    unassigned = {TAG, TAG_PII, ITEM_LABEL}
    view = adi.work_view()
    assert unassigned <= set(view["unassigned"])
    assert all(_rows(view)[op_id]["unassigned"] for op_id in unassigned)
    readiness = adi.retirement_readiness()
    assert readiness["outstanding_by_assignee"]["Unassigned"] >= len(unassigned)
    assert readiness["outstanding_by_assignee"][REN] >= len(ITEM_WORK)

    ren, ren_fabric, _ = lab.session(REN)
    # Tag work waiting on tags Ren cannot create is not approvable by him (AC-44.2).
    with pytest.raises(MigrationBlockedError):
        ren.approve([ITEM_TAGS])
    ren.approve([DESC])
    # Ren goes on leave; Adi moves his remaining tag work to the workspace team.
    adi.assign([ITEM_TAGS], scope=fakes.WS_SALES, reason="Ren on leave")
    ren.connect()
    mine = set(_rows(ren.work_view(mine=True)))
    assert DESC in mine and ITEM_TAGS not in mine
    team = _rows(ren.work_view(scope=fakes.WS_SALES))
    assert team[ITEM_TAGS]["assigned_actor"] is None
    assert team[ITEM_TAGS]["assigned_scope"] == fakes.WS_SALES
    summary = ren.execute()
    assert summary["applied"] == [DESC]
    assert ITEM_TAGS not in summary["applied"]

    # Withdrawing the assignment makes it unassigned again, with its history kept.
    adi.assign([ITEM_TAGS], reason="Nobody can create tenant tags yet")
    adi.connect()
    view = adi.work_view()
    assert ITEM_TAGS in view["unassigned"]
    rows = _rows(view)
    assert rows[ITEM_TAGS]["depends_on"] == [TAG, TAG_PII]
    assert {rows[TAG]["status"], rows[TAG_PII]["status"]} == {"blocked"}
    history = [h["value"] for h in _ops(adi)[ITEM_TAGS]["assignment_history"]]
    assert history == [
        {"actor": REN, "scope": fakes.WS_SALES},
        {"actor": None, "scope": fakes.WS_SALES},
        None,
    ]
    # The completed task keeps Ren's outcome; nothing is lost from the checklist.
    readiness = adi.retirement_readiness()
    outstanding = {r["op_id"]: r for r in readiness["outstanding"]}
    assert DESC not in outstanding
    assert ITEM_TAGS in outstanding and outstanding[ITEM_TAGS]["assigned_actor"] is None
    assert unassigned | {ITEM_TAGS} <= set(outstanding)
    assert ren_fabric.denied_calls == []
    _assert_no_write_outside_grants(lab)


def test_rens_tag_work_waiting_on_tags_he_cannot_create_is_not_shown_ready():
    """AC-44.2: an assigned task whose prerequisite is blocked must not look ready."""

    lab = Lab()
    lab.adi_plans()
    ren, *_ = lab.session(REN)
    view = ren.work_view(mine=True)
    dependencies = {d["op_id"]: d for d in view["dependencies"]}
    assert dependencies[TAG]["status"] == "blocked"
    assert dependencies[TAG]["needed_by"] == [ITEM_TAGS]
    row = _rows(view)[ITEM_TAGS]
    assert row["status"] != "ready" and row["blockers"]
