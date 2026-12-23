"""Domain settings recommendations (FR-88, TS-69)."""

from sempy_labs.migration._purview_to_fabric._effects import dispatch_record
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes

SALES = "unified_catalog:governance_domain:" + fakes.DOMAIN_SALES
ADMINS = f"domain_admins|{SALES}"
CERTIFIERS = f"domain_certifiers|{SALES}"
LABEL = f"domain_label|{SALES}"
SETTINGS = ("assign_domain_role", "set_domain_certifiers", "set_domain_default_label")


def _session(fabric=None):
    fabric = fabric or fakes.FakeFabric(admin=True)
    session, _ = fakes.make_session(
        store=MemoryStateStore(),
        fabric=fabric,
        fabric_assets=True,
        uc_domains_via_products=True,
    )
    session.connect()
    session.inventory()
    return session, fabric


def _ops(session):
    return {op["op_id"]: op for op in session.plan()["operations"]}


def test_owners_and_stewards_grant_nothing_without_a_decision():
    session, fabric = _session()
    ops = _ops(session)
    for op_id in (ADMINS, CERTIFIERS, LABEL):
        assert ops[op_id]["status"] == "needs_decision"
        assert ops[op_id]["recommendation"]["reason"]
    assert ops[ADMINS]["recommendation"]["confidence"] == "medium"
    assert "gov-sales-admins" in ops[ADMINS]["recommendation"]["reason"]
    session.approve()
    session.execute()
    assert not [w for w in fabric.writes if w[0] in SETTINGS]


def test_an_existing_gov_group_is_preferred_over_people():
    fabric = fakes.FakeFabric(admin=True)
    fabric.groups = [
        {"id": "g-admins", "name": "gov-sales-admins"},
        {"id": "g-stewards", "name": "gov-sales-stewards"},
    ]
    session, _ = _session(fabric)
    ops = _ops(session)
    admins, certifiers = ops[ADMINS], ops[CERTIFIERS]
    assert admins["recommendation"]["confidence"] == "high"
    assert admins["after"]["principals"] == [
        {"id": "g-admins", "type": "Group", "name": "gov-sales-admins"}
    ]
    # No certifiers group: the stewards group comes next.
    assert certifiers["after"]["principals"][0]["id"] == "g-stewards"


def test_an_approved_administrator_setting_runs_and_can_be_undone():
    session, fabric = _session()
    value = _ops(session)[ADMINS]["recommendation"]["value"]
    session.decide(ADMINS, "grant", value)
    session.decide(f"domain|{SALES}", "include", True)
    op = _ops(session)[ADMINS]
    assert op["status"] in ("ready", "blocked")  # waits for its domain if blocked
    session.approve()
    session.execute()
    granted = [w for w in fabric.writes if w[0] == "assign_domain_role"]
    assert granted and granted[0][2] == "Admins"
    assert fabric.domain_roles[(granted[0][1], "Admins")] == {"oid-ana"}
    undo = session.plan_undo([ADMINS])
    kinds = {o["kind"] for o in undo["operations"]}
    assert "remove_domain_role" in kinds


def test_a_role_the_tools_own_later_change_replaced_is_not_changed_in_fabric():
    """Demo dry run: "2 need attention: changed in Fabric" after a clean run, where one
    group was planned as both admin and contributor of a domain."""

    session, fabric = _session()
    value = _ops(session)[ADMINS]["recommendation"]["value"]
    session.decide(ADMINS, "grant", value)
    session.decide(f"domain|{SALES}", "include", True)
    session.approve()
    session.execute()
    task = session.state.get("tasks", ADMINS)
    dispatched = dict(dispatch_record(task))
    domain = dispatched["destination"]["domain"]
    later = dict(dispatched, destination=dict(dispatched["destination"]))
    later["destination"]["role"] = "Contributors"
    session.state.put(
        "tasks",
        {
            "record_id": "domain_contributors|later",
            "task_id": "domain_contributors|later",
            "status": "applied",
            "result": {"id": domain},
            "outcomes": [
                {"status": "applied", "at": "2999-01-01T00:00:00+00:00"}
                | {"dispatched": later}
            ],
        },
    )
    # Fabric shows the later role for that group, as the tool left it.
    fabric.domain_roles = {(domain, "Contributors"): {"oid-ana"}}
    session.refresh_fabric_reads()
    op = _ops(session)[ADMINS]
    assert not op.get("drifted")
    assert any("A later change by this migration" in w for w in op["warnings"])
    # Removed in Fabric by someone else: reported.
    fabric.domain_roles = {}
    session.refresh_fabric_reads()
    assert _ops(session)[ADMINS].get("drifted")


def test_approved_certifiers_are_guided_portal_work_never_written():
    session, fabric = _session()
    value = _ops(session)[CERTIFIERS]["recommendation"]["value"]
    session.decide(CERTIFIERS, "grant", value)
    op = _ops(session)[CERTIFIERS]
    assert op["status"] == "guided" and "Certification" in op["note"]
    session.approve()
    session.execute()
    assert not [w for w in fabric.writes if w[0] == "set_domain_certifiers"]


def test_a_changed_recommendation_needs_a_new_approval():
    session, fabric = _session()
    session.decide(ADMINS, "grant", "grant:someone-else")
    op = _ops(session)[ADMINS]
    assert op["status"] == "needs_decision"
    assert "changed since they were approved" in op["blockers"][-1]


def test_the_default_label_is_recommended_and_degrades_when_unavailable():
    fabric = fakes.FakeFabric(admin=True)
    fabric.domains.append(
        {
            "id": "55555555-2222-0000-0000-000000000001",
            "displayName": "Sales",
            "description": "",
            "parentDomainId": None,
        }
    )
    fabric.default_labels_readable = False
    session, _ = _session(fabric)
    ops = _ops(session)
    label = ops[LABEL]
    assert label["recommendation"]["label"] == "Default label: Confidential"
    assert "AC-25.5" in label["disclosures"][0]
    session.decide(f"domain|{SALES}", "reuse", "55555555-2222-0000-0000-000000000001")
    ops = _ops(session)
    label = ops[LABEL]
    assert label["status"] == "blocked"
    assert "preview" in label["blockers"][0] and "nothing else is blocked" in (
        label["blockers"][0]
    )
    assert ops[ADMINS]["status"] == "needs_decision"  # the rest is unaffected


def test_an_approved_default_label_is_set_after_approval():
    session, fabric = _session()
    value = _ops(session)[LABEL]["recommendation"]["value"]
    session.decide(LABEL, "default_label", value)
    session.approve()
    session.execute()
    writes = [w for w in fabric.writes if w[0] == "set_domain_default_label"]
    assert writes and writes[0][2] == value


FINANCE = "unified_catalog:governance_domain:" + fakes.DOMAIN_FIN


def test_without_a_recommendation_the_setting_is_kept_with_why():
    # Finance names no owners or stewards and already exists in Fabric (undecided).
    session, _ = _session()
    ops = _ops(session)
    assert ops[f"domain|{FINANCE}"]["status"] == "needs_decision"
    admins = ops[f"domain_admins|{FINANCE}"]
    assert admins["status"] == "deferred" and not admins["after"]["principals"]
    assert "Entra groups could not be looked up" in admins["blockers"][0]
    assert "gov-finance-admins" in admins["note"]
    fabric = fakes.FakeFabric(admin=True)
    fabric.groups = []
    session, _ = _session(fabric)
    admins = _ops(session)[f"domain_admins|{FINANCE}"]
    assert "no Entra group named 'gov-finance-admins' exists" in admins["note"]


def test_a_matching_group_is_recommended_for_an_existing_undecided_domain():
    fabric = fakes.FakeFabric(admin=True)
    fabric.groups = [{"id": "g-fin", "name": "gov-finance-admins"}]
    session, _ = _session(fabric)
    admins = _ops(session)[f"domain_admins|{FINANCE}"]
    assert admins["status"] == "needs_decision"
    assert admins["recommendation"]["confidence"] == "high"
    assert admins["after"]["principals"][0]["id"] == "g-fin"


def test_groups_are_looked_up_with_the_purview_sign_in_without_a_service_principal(
    monkeypatch,
):
    import requests

    from sempy_labs.migration._purview_to_fabric._fabric import (
        SemanticLinkFabricAdapter,
    )

    adapter = SemanticLinkFabricAdapter()
    assert adapter.find_groups(["gov-sales-admins"]) is None
    assert "notebook identity" in adapter.groups_problem

    class Credential:
        def get_token(self, scope):
            assert scope == "https://graph.microsoft.com/.default"
            return type("T", (), {"token": "t"})()

    class Response:
        status_code = 200

        def json(self):
            return {"value": [{"id": "g-1", "displayName": "gov-sales-admins"}]}

    monkeypatch.setattr(requests, "get", lambda url, **kw: Response())
    adapter.use_graph_credential(Credential())
    assert adapter.find_groups(["gov-sales-admins"]) == [
        {"id": "g-1", "name": "gov-sales-admins"}
    ]
    assert adapter.groups_problem is None


def test_a_failed_group_lookup_names_the_identity_kind_and_status(monkeypatch):
    import requests

    from sempy_labs.migration._purview_to_fabric._fabric import (
        SemanticLinkFabricAdapter,
    )

    adapter = SemanticLinkFabricAdapter()
    adapter.use_graph_credential(None, "notebook identity")
    assert adapter.find_groups(["g"]) is None
    assert "notebook identity, which is also the Purview sign-in" in (
        adapter.groups_problem
    )

    class Credential:
        def get_token(self, scope):
            return type("T", (), {"token": "t"})()

    class Refused:
        status_code = 403
        text = '{"error": {"code": "Authorization_RequestDenied"}}'

        def json(self):
            return {
                "error": {
                    "code": "Authorization_RequestDenied",
                    "message": "Insufficient privileges to complete the operation.",
                }
            }

    monkeypatch.setattr(requests, "get", lambda url, **kw: Refused())
    adapter.use_graph_credential(Credential(), "device code sign-in")
    assert adapter.find_groups(["g"]) is None
    problem = adapter.groups_problem
    assert "the Purview device code sign-in (denied, HTTP 403" in problem
    assert "Insufficient privileges" in problem and "Group.Read.All" in problem

    class NoToken:
        def get_token(self, scope):
            raise RuntimeError("AADSTS50076: MFA required")

    adapter.use_graph_credential(NoToken(), "device code sign-in")
    assert adapter.find_groups(["g"]) is None
    assert "could not get a Microsoft Graph token" in adapter.groups_problem
    assert "AADSTS50076" in adapter.groups_problem


def test_a_domain_without_labelled_assets_keeps_its_default_label_with_why():
    session, _ = _session()
    op = _ops(session)[f"domain_label|{FINANCE}"]
    assert op["status"] == "deferred" and op["kind"] == "set_domain_default_label"
    assert "nothing to recommend for the default sensitivity label" in op["note"]
    assert op["blockers"] == [op["note"]]


def test_a_device_code_sign_in_is_reused_for_graph_without_a_second_prompt(
    monkeypatch,
):
    import requests

    from sempy_labs.migration._purview_to_fabric._fabric import (
        SemanticLinkFabricAdapter,
    )

    seen = []

    class DeviceCode:  # azure.identity's interactive credentials carry this flag
        _disable_automatic_authentication = False

        def get_token(self, scope, **options):
            seen.append((scope, options))
            return type("T", (), {"token": "t"})()

    class Response:
        status_code = 200

        def json(self):
            return {"value": []}

    monkeypatch.setattr(requests, "get", lambda url, **kw: Response())
    adapter = SemanticLinkFabricAdapter()
    adapter.use_graph_credential(DeviceCode(), "device code sign-in")
    assert adapter.find_groups(["gov-sales-admins"]) == []
    assert seen == [("https://graph.microsoft.com/.default", {"_allow_prompt": False})]


def test_each_existing_domain_is_its_own_reuse_decision_recommended_high():
    # Two Purview domains whose names already exist in Fabric: one card each, each
    # offering its own Reuse (grouped, their choices differed and nothing could be
    # decided).
    from sempy_labs.migration._purview_to_fabric import _widget
    from tests.purview_to_fabric.test_widget import _stand_in

    fabric = fakes.FakeFabric(admin=True)
    fabric.domains.append(
        {
            "id": "fab-sales",
            "displayName": "Sales",
            "description": "",
            "parentDomainId": None,
        }
    )
    widget = _stand_in()

    def factory(form):
        session, _ = fakes.make_session(
            fabric=fabric, fabric_assets=True, uc_domains_via_products=True
        )
        return session

    ctl = _widget.MigrationController(widget, factory, lambda: [], lambda ws: [])
    ctl.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    ctl.handle({"action": "inventory"})
    ctl.handle({"action": "plan"})
    cards = [
        r
        for r in widget.decide["worklist"]["rows"]
        if r.get("kind") == "create_domain"
        and any(d.get("aspect") == "reuse" for d in r.get("decisions") or [])
    ]
    assert {r["label"] for r in cards} == {"Domain Sales", "Domain Finance"}
    for r in cards:
        assert r["rec_choice"]["aspect"] == "reuse"
        assert r["rec_choice"]["confidence"] == "high"
        # Reuse (recommended), Defer, and Rename.
        assert {d["aspect"] for d in r["decisions"]} == {"reuse", "value"}
        reuse = next(d for d in r["decisions"] if d["aspect"] == "reuse")
        assert [v for v, _ in reuse["options"]][-1] == "defer"


def test_reusing_an_existing_domain_lets_its_settings_run_and_be_undone():
    fabric = fakes.FakeFabric(admin=True)
    fabric.groups = [{"id": "g-fin", "name": "gov-finance-admins"}]
    session, _ = _session(fabric)
    domain_op = f"domain|{FINANCE}"
    admins = f"domain_admins|{FINANCE}"
    ops = _ops(session)
    assert ops[domain_op]["status"] == "needs_decision"
    assert ops[domain_op]["choice_aspect"] == "reuse"
    existing = ops[domain_op]["choices"][0]["value"]

    session.decide(domain_op, "reuse", existing)
    value = _ops(session)[admins]["recommendation"]["value"]
    session.decide(admins, "grant", value)
    ops = _ops(session)
    assert ops[domain_op]["kind"] == "reuse_domain"
    assert ops[admins]["status"] == "ready", ops[admins]["blockers"]
    assert ops[admins]["destination"]["domain"] == existing

    # The reuse writes nothing; approved with the setting, it runs first.
    session.approve([domain_op, admins])
    session.execute()
    assert session.state.get("tasks", domain_op)["status"] == "applied"
    granted = [w for w in fabric.writes if w[0] == "assign_domain_role"]
    assert len(granted) == 1 and existing in repr(granted[0])
    assert granted[0][2] == "Admins"
    assert session.state.get("tasks", admins)["status"] == "applied"

    undo = session.plan_undo([admins])
    assert [op["status"] for op in undo["operations"]] == ["ready"]
    session.approve_undo()
    session.execute_undo()
    assert any(w[0] == "unassign_domain_role" for w in fabric.writes)
    assert session.state.get("tasks", admins)["status"] == "reversed"


def test_renaming_a_domain_whose_name_exists_creates_a_new_one():
    session, _ = _session()
    domain_op = f"domain|{FINANCE}"
    session.decide(domain_op, "value", "Finance (Purview)")
    op = _ops(session)[domain_op]
    assert op["kind"] == "create_domain" and op["status"] == "ready"
    assert op["after"]["name"] == "Finance (Purview)"


def _created_domain(fabric=None, grant=False):
    fabric = fabric or fakes.FakeFabric(admin=True)
    fabric.default_labels_readable = True
    fabric.groups = [{"id": "g-sales", "name": "gov-sales-admins"}]
    session, _ = _session(fabric)
    domain_op = f"domain|{SALES}"
    run = [domain_op]
    if grant:
        session.decide(
            ADMINS, "grant", _ops(session)[ADMINS]["recommendation"]["value"]
        )
        run.append(ADMINS)
    session.approve(run)
    session.execute()
    created = session.state.get("tasks", domain_op)["result"]["id"]
    return session, fabric, domain_op, created


def _undo_op(session, task_ids, op_id):
    plan = session.plan_undo(task_ids)
    return next(op for op in plan["operations"] if op["op_id"] == f"undo|{op_id}")


def test_an_empty_unchanged_domain_the_migration_created_is_deleted_by_undo():
    session, fabric, domain_op, created = _created_domain()
    op = _undo_op(session, [domain_op], domain_op)
    assert (op["kind"], op["status"]) == ("delete_domain", "ready"), op["blockers"]
    session.approve_undo()
    session.execute_undo()
    assert ("delete_domain", created) in fabric.writes
    assert session.state.get("tasks", domain_op)["status"] == "reversed"


def test_its_granted_administrators_are_removed_before_the_domain_is_deleted():
    session, fabric, domain_op, created = _created_domain(grant=True)
    op = _undo_op(session, [domain_op, ADMINS], domain_op)
    assert op["status"] == "ready", op["blockers"]
    assert f"undo|{ADMINS}" in op["depends_on"]
    session.approve_undo()
    session.execute_undo()
    kinds = [w[0] for w in fabric.writes]
    assert kinds.index("unassign_domain_role") < kinds.index("delete_domain")


def test_a_role_added_after_the_domain_was_created_keeps_it():
    session, fabric, domain_op, created = _created_domain(grant=True)
    # Undoing the domain without its administrators setting.
    op = _undo_op(session, [domain_op], domain_op)
    assert op["status"] == "blocked"
    assert any(
        "added after the migration created the domain" in b for b in op["blockers"]
    )
    fabric.domain_roles[(created, "Admin")] = {"someone-else"}
    op = _undo_op(session, [domain_op, ADMINS], domain_op)
    assert op["status"] == "blocked"


def test_unreadable_domain_roles_need_a_recorded_review():
    session, fabric, domain_op, created = _created_domain()
    fabric.fail["list_domain_role_assignments"] = [fakes.fabric_error("denied", 403)]
    op = _undo_op(session, [domain_op], domain_op)
    assert op["status"] == "blocked"
    assert any(
        "(domain roles)" in b and "record the review" in b for b in op["blockers"]
    )
    session.decide(op["op_id"], "attest", True)
    fabric.fail["list_domain_role_assignments"] = [fakes.fabric_error("denied", 403)]
    assert _undo_op(session, [domain_op], domain_op)["status"] == "ready"


def test_a_kernel_without_a_group_lookup_plans_the_groups_the_saved_plan_resolved():
    """Fabric round 16: a second kernel had no Graph credential, so its plan deferred a
    domain role the first kernel had recommended (deferred 80 -> 81). Groups that cannot
    be looked up now are the ones the saved plan resolved; a lookup that runs and finds
    none still finds none."""

    fabric = fakes.FakeFabric(admin=True)
    fabric.groups = [{"id": "g-fin", "name": "gov-finance-admins"}]
    session, _ = _session(fabric)
    first = _ops(session)[f"domain_admins|{FINANCE}"]
    assert first["recommendation"]["confidence"] == "high"
    fabric.groups = None  # a new kernel: no Graph credential
    restarted, _ = fakes.make_session(
        store=session.store,
        fabric=fabric,
        migration_id=session.state.migration["migration_id"],
        fabric_assets=True,
        uc_domains_via_products=True,
    )
    restarted.connect()
    restarted.saved_operations()  # opening reads the saved plan
    again = _ops(restarted)[f"domain_admins|{FINANCE}"]
    assert again == first
    fabric.groups = []  # looked up: the group is gone
    restarted.read_cache.invalidate()
    gone = _ops(restarted)[f"domain_admins|{FINANCE}"]
    assert gone["status"] == "deferred"
    assert "no Entra group named 'gov-finance-admins'" in gone["note"]
