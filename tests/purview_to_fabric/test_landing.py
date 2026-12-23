"""Data landing: prerequisites (FR-21), mirrors (FR-22), shortcuts (FR-23), readiness (FR-24)
and landing undo (AC-33.2, AC-33.3, NFR-06)."""

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._coverage import outcome_for
from sempy_labs.migration._purview_to_fabric._report import render_markdown
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes

SQL = "mirror|azuresqldatabase|contoso.database.windows.net|sales"
START = "mirror_start|azuresqldatabase|contoso.database.windows.net|sales"
MYSQL = "mirror|azuremysql|contoso-mysql.mysql.database.azure.com|shop"
DELTA = "shortcut|data_map:asset:g-delta"
LAKE = "shortcut|data_map:asset:g-lake"
S3 = "shortcut|data_map:asset:g-s3"
SQL_PREREQS = ("identity", "grants", "network", "target_protection")


def _session(fabric=None, **options):
    fabric = fabric or fakes.FakeFabric()
    session, http = fakes.make_session(
        fabric=fabric,
        store=MemoryStateStore(),
        fabric_assets=True,
        landing_assets=True,
        **options,
    )
    session.connect()
    session.inventory()
    return session, fabric, http


def _op(session, op_id):
    return next(o for o in session.plan()["operations"] if o["op_id"] == op_id)


def _prepare_sql(session, prereqs=SQL_PREREQS):
    session.decide(SQL, "connection", fakes.CONN_SQL)
    for key in prereqs:
        session.decide(SQL, f"prereq:{key}", True)
    # The source server's identity is given access to the mirror by hand (it cannot be
    # looked up in this fake tenant).
    session.decide(START, "prereq:source_access", True)


def _prepare_shortcut(session, op_id):
    session.decide(op_id, "connection", fakes.CONN_ADLS)
    session.decide(op_id, "lakehouse", fakes.LAKEHOUSE_LANDING)


def _mirrored(fabric=None):
    session, fabric, http = _session(fabric)
    _prepare_sql(session)
    session.approve([SQL, START])
    session.execute()
    session.execute()  # start waits for a verified mirror identity
    return session, fabric, http


def _writes(fabric, kind):
    return [w for w in fabric.writes if w[0] == kind]


def _mounted(definition):
    return [
        t["source"]["typeProperties"]["tableName"]
        for t in definition["properties"].get("mountedTables", [])
    ]


# FR-21 prerequisites ---------------------------------------------------------------------------
def test_a_connection_this_identity_cannot_use_blocks_without_retrying():
    fabric = fakes.FakeFabric()
    fabric.connection_denied.add(fakes.CONN_SQL)
    session, _, _ = _session(fabric)
    _prepare_sql(session)
    op = _op(session, SQL)
    assert op["status"] == "blocked"
    assert "cannot be used by your identity" in " ".join(op["blockers"])

    fabric.connection_denied.clear()
    session.approve([SQL])
    fabric.connection_denied.add(fakes.CONN_SQL)  # revoked after approval
    summary = session.execute()
    assert SQL in summary["blocked"] and _writes(fabric, "create_mirror") == []
    assert "cannot be used by your identity" in " ".join(_op(session, SQL)["blockers"])


def test_missing_source_setup_is_named_as_guided_setup_and_never_performed():
    session, fabric, _ = _session()
    session.decide(SQL, "connection", fakes.CONN_SQL)
    op = _op(session, SQL)
    assert op["status"] == "needs_decision"
    text = " ".join(op["blockers"])
    assert "Guided setup pending" in text and "managed identity" in text
    assert all(not c["done"] for c in op["checklist"])
    assert fabric.writes == []


def test_completed_setup_is_recorded_and_verified_before_execution_is_proposed():
    session, _, _ = _session()
    _prepare_sql(session)
    op = _op(session, SQL)
    assert op["status"] == "ready"
    assert all(c["done"] and c["by"] == "adi@contoso.com" for c in op["checklist"])
    assert any("Contoso SQL" in w for w in op["warnings"])  # the connection was read


def test_protection_gaps_are_disclosed_and_unverified_protection_blocks_replication():
    session, fabric, _ = _session()
    _prepare_sql(session, prereqs=("identity", "grants", "network"))
    op = _op(session, SQL)
    assert any("row-level security" in d for d in op["disclosures"])
    assert op["status"] == "needs_decision"
    assert "protection is set up and verified" in " ".join(op["blockers"])
    session.approve()
    session.execute()
    assert _writes(fabric, "create_mirror") == []


# FR-22 mirroring ---------------------------------------------------------------------------------
def test_execution_records_the_mirror_identity_and_selected_tables():
    session, fabric, _ = _mirrored()
    task = session.state.get("tasks", SQL)
    assert task["status"] == contract.APPLIED
    mirror = fabric.mirrors[task["result"]["id"]]
    assert task["result"]["tables"] == ["dbo.Customers", "dbo.Orders"]
    assert sorted(_mounted(mirror["definition"])) == ["Customers", "Orders"]
    assert session.state.get("tasks", START)["status"] == contract.APPLIED


def test_the_plan_discloses_replication_operation_load_and_costs():
    session, _, _ = _session()
    text = " ".join(_op(session, SQL)["disclosures"])
    for phrase in (
        "Data replication",
        "Ongoing operation",
        "Source load",
        "Capacity and storage",
        "Egress",
    ):
        assert phrase in text


def test_a_documented_preview_source_is_not_blocked_for_being_preview():
    session, _, _ = _session()
    session.decide(MYSQL, "connection", fakes.CONN_SQL)
    for key in ("supported", "binlog", "target_protection"):
        session.decide(MYSQL, f"prereq:{key}", True)
    op = _op(session, MYSQL)
    assert op["status"] == "ready"
    assert any("preview" in w for w in op["warnings"])


def test_views_are_excluded_explicitly_rather_than_counted_as_mirrored():
    session, _, _ = _session()
    _prepare_sql(session)
    op = _op(session, SQL)
    assert any("vOrders" in w and "excluded" in w for w in op["warnings"])
    assert "vOrders" not in _mounted(op["destination"]["definition"])


def test_guided_catalog_paths_are_never_created():
    session, fabric, _ = _session()
    ops = [o for o in session.plan()["operations"] if o["kind"] == "guided_landing"]
    assert {o["status"] for o in ops} == {"guided"} and len(ops) == 2
    assert any("Datasphere" in o["note"] for o in ops)
    assert any("Kusto database shortcut" in o["note"] for o in ops)
    session.approve()
    session.execute()
    assert not any(w[0] in ("create_mirror", "create_shortcut") for w in fabric.writes)


def test_selected_tables_are_always_listed_so_scope_never_expands_silently():
    session, fabric, _ = _session()
    _prepare_sql(session)
    session.decide(SQL, "tables", ["dbo.Orders"])
    op = _op(session, SQL)
    assert _mounted(op["destination"]["definition"]) == ["Orders"]
    session.approve([SQL])
    session.execute()
    mirror = next(iter(fabric.mirrors.values()))
    assert _mounted(mirror["definition"]) == ["Orders"]


def test_an_all_tables_choice_states_its_continuing_scope():
    session, _, _ = _session()
    _prepare_sql(session)
    plan = session.decide(SQL, "scope", "all")
    op = next(o for o in plan["operations"] if o["op_id"] == SQL)
    assert "mountedTables" not in op["destination"]["definition"]["properties"]
    assert "FUTURE tables" in op["disclosures"][0]


def _add_source_table(http, name):
    def add(payload):
        payload["entities"].append(
            fakes._entity(
                f"g-{name.lower()}",
                "azure_sql_table",
                name,
                f"mssql://contoso.database.windows.net/sales/dbo/{name}",
            )
        )
        return payload

    fakes.patch_route(http, "GET", "/entity/bulk", add)

    def hit(payload):
        payload["value"] = payload.get("value", []) + (
            [{"id": f"g-{name.lower()}"}] if payload.get("value") else []
        )
        return payload

    fakes.patch_route(http, "POST", "/search/query", hit)


def test_new_source_tables_never_join_an_approved_or_running_mirror_silently():
    session, fabric, http = _session()
    _prepare_sql(session)
    session.approve([SQL])
    _add_source_table(http, "Invoices")
    session.inventory()
    summary = session.execute()
    assert SQL in summary["blocked"] and _writes(fabric, "create_mirror") == []

    session.approve([SQL])
    session.execute()
    mirror = next(iter(fabric.mirrors.values()))
    assert "Invoices" in _mounted(mirror["definition"])
    _add_source_table(http, "Payments")
    report = session.reassess()
    update = f"gen2|{SQL}"
    assert update in report["new_work"]
    session.execute()
    assert "Payments" not in _mounted(mirror["definition"])
    session.approve([update])
    session.execute()
    assert "Payments" in _mounted(mirror["definition"])


def test_a_table_scope_change_does_not_start_replication_again():
    session, fabric, http = _mirrored()
    _add_source_table(http, "Payments")
    report = session.reassess()
    assert f"gen2|{SQL}" in report["new_work"]
    assert not any("mirror_start" in op_id for op_id in report["new_work"])
    assert (
        next(o for o in session.plan()["operations"] if o["op_id"] == START)["status"]
        == "applied"
    )


def test_an_unfinished_scope_change_never_hides_the_mirror_in_place():
    session, fabric, http = _mirrored()
    item_id = session.state.get("tasks", SQL)["result"]["id"]
    _add_source_table(http, "Payments")
    session.reassess()
    session.approve([f"gen2|{SQL}"])
    session.decide(SQL, "tables", ["dbo.Orders"])  # changed after approval
    session.execute()
    assert session.state.get("tasks", f"gen2|{SQL}")["status"] == contract.BLOCKED
    op = next(o for o in session.plan()["operations"] if o["op_id"] == f"gen2|{SQL}")
    assert (
        op["kind"] == "update_mirror_tables" and op["destination"]["item_id"] == item_id
    )
    landed = {m["name"]: m for m in session.matches() if m.get("landed")}
    assert landed["sales"]["status"] == "matched"
    assert SQL in {r["task_id"] for r in session.landing_readiness()}


def _existing_mirror(fabric, name="SalesMirror"):
    return fabric.add_mirror(
        fakes.WORKSPACE_ID,
        name,
        {
            "properties": {
                "source": {
                    "type": "AzureSqlDatabase",
                    "typeProperties": {"connection": fakes.CONN_SQL},
                },
                "target": {"type": "MountedRelationalDatabase", "typeProperties": {}},
                "mountedTables": [
                    {
                        "source": {
                            "typeProperties": {
                                "schemaName": "dbo",
                                "tableName": "Orders",
                            }
                        }
                    }
                ],
            }
        },
    )


def test_an_existing_mirror_of_the_same_source_is_recorded_not_recreated():
    fabric = fakes.FakeFabric()
    existing = _existing_mirror(fabric)
    session, _, _ = _session(fabric)
    op = _op(session, SQL)
    assert op["kind"] == "reuse_mirror" and op["destination"]["item_id"] == existing
    assert any("not added automatically" in w for w in op["warnings"])
    session.approve([SQL])
    session.execute()
    assert session.state.get("tasks", SQL)["result"]["id"] == existing
    assert _writes(fabric, "create_mirror") == []
    # Once recorded, someone else's mirror is never updated or started.
    plan = session.plan()
    op = next(o for o in plan["operations"] if o["op_id"] == SQL)
    assert (op["kind"], op["status"]) == ("reuse_mirror", "applied")
    assert not any(
        o["kind"] in ("start_mirror", "update_mirror_tables")
        for o in plan["operations"]
        if SQL.split("|", 1)[1] in o["op_id"]
    )
    session.approve()
    session.execute()
    assert not any(w[0] in ("update_mirror", "start_mirroring") for w in fabric.writes)


def test_choosing_one_of_two_representations_keeps_the_other():
    fabric = fakes.FakeFabric()
    first = _existing_mirror(fabric, "SalesMirror")
    second = _existing_mirror(fabric, "SalesMirror2")
    session, _, _ = _session(fabric)
    assert _op(session, SQL)["status"] == "needs_decision"
    plan = session.decide(SQL, "reuse", second)
    op = next(o for o in plan["operations"] if o["op_id"] == SQL)
    assert op["destination"]["item_id"] == second
    assert any("stay as they are" in w for w in op["warnings"])
    session.approve([SQL])
    session.execute()
    assert first in fabric.mirrors and second in fabric.mirrors


def test_table_values_are_never_applied_to_the_mirrored_database():
    session, fabric, _ = _mirrored()
    item_id = session.state.get("tasks", SQL)["result"]["id"]
    landed = {m["name"]: m for m in session.matches() if m.get("landed")}
    assert landed["sales"]["item_level"] is True
    assert landed["Customers"]["item_level"] is False
    plan = session.plan()
    descriptions = [
        o
        for o in plan["operations"]
        if o["kind"] == "set_item_description"
        and o["destination"].get("item_id") == item_id
    ]
    # The database's own description applies; table descriptions never do.
    assert [o["after"] for o in descriptions] == ["Sales OLTP database"]
    assert "Table and column descriptions" in [
        d["capability"] for d in plan["deferred"]
    ]


# FR-23 shortcuts -------------------------------------------------------------------------------------
def test_storage_shortcuts_record_their_exact_target_and_identity():
    session, fabric, _ = _session()
    for op_id in (LAKE, S3):
        _prepare_shortcut(session, op_id)
    session.approve([LAKE, S3])
    session.execute()
    lake = session.state.get("tasks", LAKE)
    assert lake["result"]["id"] == "Files/landing"
    target = lake["outcomes"][-2]["dispatched"]["destination"]["target"]["adlsGen2"]
    assert (target["location"], target["subpath"]) == (
        "https://contoso.dfs.core.windows.net",
        "/raw/landing",
    )
    s3 = fabric.shortcuts[
        (fakes.WORKSPACE_ID, fakes.LAKEHOUSE_LANDING, "Files", "exports")
    ]
    assert s3["target"]["amazonS3"]["subpath"] == "/exports"


def test_files_never_claim_table_recognition():
    session, _, _ = _session()
    _prepare_shortcut(session, LAKE)
    op = _op(session, LAKE)
    assert op["destination"]["path"] == "Files"
    assert [c["value"] for c in op["choices"]] == ["Files"]
    assert any("none is counted as migrated" in d for d in op["disclosures"])
    plan = session.decide(LAKE, "representation", "Tables")
    forced = next(o for o in plan["operations"] if o["op_id"] == LAKE)
    assert forced["status"] == "blocked"
    lake = next(
        o for o in session.state.records("source_objects") if o["source_id"] == "g-lake"
    )
    assert "not counted as migrated" in outcome_for(lake)["note"]


def test_a_verified_delta_path_becomes_a_tables_shortcut():
    session, _, _ = _session()
    _prepare_shortcut(session, DELTA)
    op = _op(session, DELTA)
    assert op["destination"]["path"] == "Tables" and op["status"] == "ready"
    assert op["landing"]["table_recognition"] is True


def test_storage_shortcuts_target_delta_tables_and_folders_once():
    from sempy_labs.migration._purview_to_fabric._landing import shortcut_candidates

    adls = "Azure Data Lake Storage Gen2"
    root = "https://acct.dfs.core.windows.net/lake"
    paths = [
        "",
        "/delta/",
        "/delta/orders/",
        "/delta/orders/_delta_log/",
        "/delta/orders/{SparkPartitions}",
        "/delta/orders/_p{N}f_loaded.json",
        "/delta/orders/region=eu/",
        "/csv/",
        "/csv/rates/",
        "/csv/rates/rates.csv",
        "/csv/rates/_p{N}f_loaded.json",
        "/raw/{Year}/{Month}/events.json",
        "/raw/{Year}/{Month}/audit.json",
        "/readme.txt",
    ]
    storage = [
        (adls, {"object_key": f"k{i}", "name": p, "qualified_name": root + p})
        for i, p in enumerate(paths)
    ]
    chosen = {
        asset["qualified_name"].replace(root, "", 1): asset
        for _, asset in shortcut_candidates(storage)
    }
    # One Tables-eligible shortcut per Delta table, one per folder, none for the log.
    assert sorted(chosen) == [
        "/csv/rates/",
        "/delta/orders/",
        "/raw/{Year}/{Month}/audit.json",
        "/readme.txt",
    ]
    assert chosen["/delta/orders/"].get("_delta_root") is True
    assert not chosen["/csv/rates/"].get("_delta_root")
    # A file in the container's root: its folder holds the rest, so it is not widened.
    assert chosen["/readme.txt"]["_file_overlap"] is True


def test_an_existing_shortcut_with_another_target_needs_an_explicit_overwrite():
    fabric = fakes.FakeFabric()
    fabric.shortcuts[
        (fakes.WORKSPACE_ID, fakes.LAKEHOUSE_LANDING, "Files", "landing")
    ] = {
        "path": "Files",
        "name": "landing",
        "target": {
            "type": "adlsGen2",
            "adlsGen2": {
                "location": "https://other.dfs.core.windows.net",
                "subpath": "/x",
            },
        },
    }
    session, _, _ = _session(fabric)
    _prepare_shortcut(session, LAKE)
    op = _op(session, LAKE)
    assert op["status"] == "needs_decision" and "overwrite" in " ".join(op["blockers"])
    session.decide(LAKE, "overwrite", True)
    session.approve([LAKE])
    session.execute()
    assert _writes(fabric, "create_shortcut") == [
        ("create_shortcut", "Files/landing", True)
    ]


def test_shortcuts_landing_in_one_lakehouse_list_its_shortcuts_once():
    """Seen in Fabric: a destination for a group of shortcuts in an existing lakehouse
    read each shortcut on its own, one slow call each, for many minutes."""

    from sempy_labs.migration._purview_to_fabric import _destinations as dest

    fabric = fakes.FakeFabric()
    fabric.shortcuts[
        (fakes.WORKSPACE_ID, fakes.LAKEHOUSE_LANDING, "Files", "landing")
    ] = {
        "path": "Files",
        "name": "landing",
        "target": {
            "type": "adlsGen2",
            "adlsGen2": {"location": "https://other.dfs.core.windows.net"},
        },
    }
    listed = fabric.list_shortcuts
    # A listing leaves out the details of targets the caller cannot access.
    fabric.list_shortcuts = lambda *a: [
        dict(s, path="/" + s["path"], name=s["name"].upper(), target={"type": "x"})
        for s in listed(*a)
    ]
    session, _, _ = _session(fabric)
    singles = []
    read = fabric.get_shortcut
    fabric.get_shortcut = lambda *a: singles.append(a[3]) or read(*a)
    group = _op(session, LAKE)["destination_group"]
    entry = {
        "workspace": {"id": fakes.WORKSPACE_ID, "name": "Migration"},
        "lakehouse": {"id": fakes.LAKEHOUSE_LANDING, "name": "landing"},
    }
    plan = session.decide(dest.subject(group), dest.ASPECT, entry)
    landed = [
        o
        for o in plan["operations"]
        if o.get("destination_group") == group and o["kind"] == "create_shortcut"
    ]
    assert len(landed) > 1
    assert fabric.shortcut_listings == 1
    # Only a listed shortcut without its target's details is read on its own.
    assert singles == ["landing"]


def test_invalid_names_are_reported_never_renamed():
    session, fabric, _ = _session()
    _prepare_shortcut(session, DELTA)
    plan = session.decide(DELTA, "value", "sales delta")
    op = next(o for o in plan["operations"] if o["op_id"] == DELTA)
    assert op["status"] == "blocked" and op["destination"]["name"] == "sales delta"
    assert "never renamed" in " ".join(op["blockers"])


# FR-24 readiness ---------------------------------------------------------------------------------------
def test_creation_does_not_imply_readiness_and_dependents_wait_for_identity():
    fabric = fakes.FakeFabric()
    fabric.mirror_provisioning_reads = 2
    session, _, _ = _session(fabric)
    _prepare_sql(session)
    session.approve([SQL, START])
    summary = session.execute()
    assert SQL in summary["applied"] and START in summary["blocked"]
    assert (
        "not verified yet"
        in session.state.get("tasks", START)["outcomes"][-1]["detail"]
    )
    readiness = {r["task_id"]: r for r in session.landing_readiness()}
    assert readiness[SQL]["state"] in ("provisioning", "not_started")
    session.execute()
    assert session.state.get("tasks", START)["status"] == contract.APPLIED
    assert {r["task_id"]: r for r in session.landing_readiness()}[SQL][
        "state"
    ] == "ready"


def test_a_tables_shortcut_awaiting_discovery_stays_pending():
    fabric = fakes.FakeFabric()
    fabric.discover_tables = False
    session, _, _ = _session(fabric)
    _prepare_shortcut(session, DELTA)
    session.approve([DELTA])
    session.execute()
    readiness = {r["task_id"]: r for r in session.landing_readiness()}
    assert readiness[DELTA]["state"] == "pending_discovery"


def test_failed_replication_and_the_created_mirror_are_both_reported():
    fabric = fakes.FakeFabric()
    fabric.mirror_table_failures.add("dbo.Customers")
    session, fabric, _ = _mirrored(fabric)
    readiness = {r["task_id"]: r for r in session.landing_readiness()}
    assert readiness[SQL]["state"] == "failed"
    assert readiness[SQL]["failed_tables"] == ["dbo.Customers"]
    report = render_markdown(session.report())
    assert "Landing readiness" in report and "dbo.Customers" in report
    assert session.state.get("tasks", SQL)["result"]["id"] in report


# Landing undo (AC-33.2, AC-33.3, NFR-06) ----------------------------------------------------------------
def _attest(session, plan):
    for op in plan["operations"]:
        if any("record the review" in b for b in op["blockers"]):
            session.decide(op["op_id"], "attest", True)


def test_undo_removes_only_the_shortcut_object_never_its_target():
    session, fabric, _ = _session()
    _prepare_shortcut(session, LAKE)
    session.approve([LAKE])
    session.execute()
    storage = {k: list(v) for k, v in fabric.storage.items()}
    op = session.plan_undo([LAKE])["operations"][0]
    assert op["kind"] == "delete_shortcut" and op["status"] == "blocked"
    # The Undo plan names the lakehouse, not its ID (training findings).
    lakehouse = fabric.get_item(fakes.WORKSPACE_ID, fakes.LAKEHOUSE_LANDING)[
        "displayName"
    ]
    assert op["destination_label"] == f"Files/landing in lakehouse '{lakehouse}'"
    _attest(session, session.plan_undo())
    session.approve_undo()
    session.execute_undo()
    assert (
        fakes.WORKSPACE_ID,
        fakes.LAKEHOUSE_LANDING,
        "Files",
        "landing",
    ) not in fabric.shortcuts
    assert fabric.storage == storage
    assert _writes(fabric, "delete_shortcut") == [("delete_shortcut", "Files/landing")]


def test_a_mirror_is_removed_only_after_stopping_consent_and_review():
    session, fabric, _ = _mirrored()
    item_id = session.state.get("tasks", SQL)["result"]["id"]
    only = {o["reverses"]: o for o in session.plan_undo([SQL])["operations"]}[SQL]
    assert only["status"] == "blocked" and "Replication is running" in " ".join(
        only["blockers"]
    )

    plan = session.plan_undo([SQL, START])
    ops = {o["reverses"]: o for o in plan["operations"]}
    assert ops[SQL]["depends_on"] == [f"undo|{START}"]
    assert "data-copy deletion" in " ".join(ops[SQL]["blockers"])
    _attest(session, plan)
    session.approve_undo()
    session.execute_undo()
    assert item_id in fabric.mirrors  # no consent to delete the copy yet
    assert fabric.mirrors[item_id]["status"] == "Stopped"

    session.decide(f"undo|{SQL}", "delete_data", "delete")
    session.approve_undo()
    session.execute_undo()
    assert item_id not in fabric.mirrors
    assert session.state.get("tasks", SQL)["status"] == contract.REVERSED


def test_a_mirror_is_not_deleted_while_replication_is_still_stopping():
    session, fabric, _ = _mirrored()
    fabric.mirror_stopping_reads = 2
    item_id = session.state.get("tasks", SQL)["result"]["id"]
    _attest(session, session.plan_undo([SQL, START]))
    session.decide(f"undo|{SQL}", "delete_data", "delete")
    session.approve_undo()
    summary = session.execute_undo()
    assert f"undo|{SQL}" in summary["blocked"] and item_id in fabric.mirrors
    session.approve_undo()
    session.execute_undo()
    assert item_id not in fabric.mirrors


def test_the_adapter_reads_a_missing_table_error_as_no_error(monkeypatch):
    import pandas as pd
    import sempy_labs.mirrored_database as mirrored

    from sempy_labs.migration._purview_to_fabric._fabric import (
        SemanticLinkFabricAdapter,
    )

    frame = pd.DataFrame(
        [
            {
                "Source Schema Name": "dbo",
                "Source Table Name": "Orders",
                "Status": "Replicating",
                "Error Message": "None",  # what the wrapper's str cast produces
            }
        ]
    )
    monkeypatch.setattr(mirrored, "get_tables_mirroring_status", lambda *a, **k: frame)
    rows = SemanticLinkFabricAdapter().get_tables_mirroring_status("ws", "item")
    assert rows == [
        {"schema": "dbo", "table": "Orders", "status": "Replicating", "error": None}
    ]


def test_reused_landings_are_never_deleted():
    fabric = fakes.FakeFabric()
    existing = _existing_mirror(fabric)
    session, _, _ = _session(fabric)
    session.approve([SQL])
    session.execute()
    op = session.plan_undo([SQL])["operations"][0]
    assert (op["kind"], op["status"]) == ("keep", "noop")
    session.approve_undo()
    session.execute_undo()
    assert existing in fabric.mirrors


# Live round 2: a mirror created through the API stays "Initializing" for a while,
# and its source server's managed identity gets no access to it ----------------------
def test_the_start_waits_while_the_new_mirror_is_initializing(monkeypatch):
    from sempy_labs.migration._purview_to_fabric import _execution

    monkeypatch.setattr(_execution, "MIRROR_START_POLL_SECONDS", 0)
    fabric = fakes.FakeFabric()
    fabric.mirror_initializing_reads = 3
    session, _, _ = _session(fabric)
    _prepare_sql(session)
    session.approve([SQL, START])
    said = []
    session.execute(progress=said.append)
    session.execute(progress=said.append)
    assert session.state.get("tasks", START)["status"] == contract.APPLIED
    assert len(_writes(fabric, "start_mirroring")) == 1
    assert any("finish initializing" in s for s in said)


def test_a_mirror_still_initializing_after_the_wait_is_started_on_the_next_run(
    monkeypatch,
):
    from sempy_labs.migration._purview_to_fabric import _execution

    monkeypatch.setattr(_execution, "MIRROR_START_WAIT_SECONDS", 0)
    fabric = fakes.FakeFabric()
    fabric.mirror_initializing_reads = None  # until the test says otherwise
    session, _, _ = _session(fabric)
    _prepare_sql(session)
    session.approve([SQL, START])
    session.execute()
    session.execute()
    task = session.state.get("tasks", START)
    assert task["status"] != contract.APPLIED and not _writes(fabric, "start_mirroring")
    assert "still initializing" in task["outcomes"][-1]["detail"]
    for mirror in fabric.mirrors.values():
        mirror["status"] = "Initialized"
    session.execute()
    assert session.state.get("tasks", START)["status"] == contract.APPLIED


class _GrantingFabric(fakes.FakeFabric):
    def add_workspace_role(self, workspace_id, role, principal):
        row = dict(
            object_id=principal["id"],
            type=principal["type"],
            role=role,
            assignment_id="assignment-" + principal["id"],
            name=principal["id"],
        )
        self.principals.setdefault(workspace_id, []).append(row)
        self.writes.append(("add_workspace_role", workspace_id, principal["id"], role))
        return {"id": row["assignment_id"]}

    def remove_workspace_role(self, workspace_id, assignment_id):
        self.principals[workspace_id] = [
            p
            for p in self.principals.get(workspace_id, [])
            if p.get("assignment_id") != assignment_id
        ]
        self.writes.append(("remove_workspace_role", workspace_id, assignment_id))


ACCESS = "mirror_access|azuresqldatabase|contoso.database.windows.net|sales"


def test_a_workspace_admin_grants_the_source_server_access_before_the_start():
    fabric = _GrantingFabric()
    fabric.managed_identities["contoso"] = "oid-contoso-sami"
    session, _, _ = _session(fabric)
    session.decide(SQL, "connection", fakes.CONN_SQL)
    for key in SQL_PREREQS:
        session.decide(SQL, f"prereq:{key}", True)
    grant, start = _op(session, ACCESS), _op(session, START)
    assert grant["kind"] == "assign_workspace_role"
    assert grant["destination"]["principals"] == [
        {"id": "oid-contoso-sami", "type": "ServicePrincipal"}
    ]
    assert grant["destination"]["role"] == "Contributor"
    assert grant["status"] == "needs_decision"  # access is never Automatic
    assert ACCESS in start["depends_on"] and not start["checklist"]

    session.decide(ACCESS, "grant", "grant")
    session.approve([SQL, ACCESS, START])
    for _ in range(3):
        session.execute()
    assert _writes(fabric, "add_workspace_role") == [
        ("add_workspace_role", fakes.WORKSPACE_ID, "oid-contoso-sami", "Contributor")
    ]
    assert session.state.get("tasks", START)["status"] == contract.APPLIED

    plan = session.plan_undo([ACCESS])
    undo = [o for o in plan["operations"] if o["kind"] == "remove_workspace_role"]
    assert len(undo) == 1


def test_without_workspace_admin_the_access_is_a_step_done_by_hand():
    fabric = fakes.FakeFabric()
    fabric.managed_identities["contoso"] = "oid-contoso-sami"
    fabric.principals[fakes.WORKSPACE_ID][0]["role"] = "Contributor"
    session, _, _ = _session(fabric)
    session.decide(SQL, "connection", fakes.CONN_SQL)
    for key in SQL_PREREQS:
        session.decide(SQL, f"prereq:{key}", True)
    assert ACCESS not in {o["op_id"] for o in session.plan()["operations"]}
    start = _op(session, START)
    (step,) = start["checklist"]
    assert step["key"] == "source_access" and not step["done"]
    assert "Manage permissions" in step["label"] and "'contoso'" in step["label"]
    assert start["status"] == "needs_decision"
    assert any("Workspace Admin" in w for w in start["warnings"])
    session.decide(START, "prereq:source_access", True)
    assert _op(session, START)["status"] == "ready"


def test_a_started_mirror_that_does_not_replicate_names_the_source_server_access():
    fabric = fakes.FakeFabric()
    session, fabric, _ = _mirrored(fabric)
    for mirror in fabric.mirrors.values():
        mirror["status"] = "Initialized"  # started, but nothing moved
    readiness = {r["task_id"]: r for r in session.landing_readiness()}[SQL]
    assert readiness["likely_cause"] == "source_identity"
    assert readiness["detail"].startswith("Started, but no rows have replicated yet.")
    assert "'contoso'" in readiness["detail"] and "22736" in readiness["detail"]


def test_a_postgresql_mirror_needs_its_server_identity_like_azure_sql():
    """Learn: the portal grants a PostgreSQL flexible server's managed identity Read and
    Write on its mirror, as for Azure SQL; an API-created mirror does not get it.
    Cosmos DB replicates through its connection and needs no source identity."""

    from sempy_labs.migration._purview_to_fabric._landing import (
        MIRROR_FAMILIES,
        source_identity_server,
    )

    pg = "mirror|azurepostgresql|contoso-pg.postgres.database.azure.com|sales"
    assert source_identity_server(pg) == "contoso-pg"
    assert "managed_identity" in dict(
        MIRROR_FAMILIES["Azure Database for PostgreSQL"]["prereqs"]
    )
    cosmos = "mirror|cosmosdb|contoso-cosmos.documents.azure.com|orders"
    assert source_identity_server(cosmos) is None
