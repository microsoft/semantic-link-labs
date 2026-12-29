"""Coverage and reports (FR-06, FR-35, FR-36) and the spec's mapping boundaries."""

import json

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._coverage import (
    DEFINITION_RULES,
    RELATIONSHIP_RULES,
    outcome_for,
    source_for_type,
)
from sempy_labs.migration._purview_to_fabric._report import (
    export_diagnostics,
    render_markdown,
)
from tests.purview_to_fabric import fakes


def _inventoried(**options):
    session, _ = fakes.make_session(**options)
    session.connect()
    session.preflight()
    session.inventory()
    return session


# FR-06 Coverage -------------------------------------------------------------------
def test_every_object_has_exactly_one_current_outcome():
    session = _inventoried()
    coverage = session.coverage()
    snapshot = session.state.latest_snapshot()
    objects = session.state.records(
        "source_objects", snapshot_id=snapshot["snapshot_id"]
    )
    assert (
        coverage["total_objects"] == len(objects) - coverage["merged_duplicate_assets"]
    )
    assert sum(coverage["by_disposition"].values()) == coverage["total_objects"]
    assert coverage["merged_duplicate_assets"] == 1  # UC Orders mirrors Data Map Orders
    for obj in objects:
        assert outcome_for(obj)["disposition"] in contract.DISPOSITIONS
    assert coverage["visibility"]["complete"]
    assert sum(v for v in coverage["percentages"].values()) == pytest.approx(
        100, abs=0.5
    )


def test_file_assets_are_not_counted_as_table_metadata():
    outcome = outcome_for(
        {"object_type": "asset", "source_type": "azure_datalake_gen2_path"}
    )
    assert outcome["disposition"] == contract.EXECUTE
    assert "not counted as migrated" in outcome["note"]
    assert (
        outcome_for(
            {
                "object_type": "column",
                "source_type": "azure_datalake_gen2_resource_set_column",
            }
        )["disposition"]
        == contract.PRESERVE
    )
    session = _inventoried()
    adls = next(
        s
        for s in session.coverage()["by_source"]
        if s["source"] == "Azure Data Lake Storage Gen2"
    )
    assert adls["file_assets"] == 1


def test_percentages_are_undefined_for_partial_visibility_or_no_objects():
    partial = _inventoried(deny_collections=True).coverage()
    assert all(v is None for v in partial["percentages"].values())
    assert "unknown" in partial["percentage_note"]
    empty = _inventoried(empty=True).coverage()
    assert all(v is None for v in empty["percentages"].values())
    assert "no governed objects" in empty["percentage_note"]


def test_critical_gaps_show_partner_consideration_without_replacement_claim():
    session = _inventoried()
    coverage = session.coverage(critical_sources=["Teradata"])
    assert [g["source"] for g in coverage["critical_gaps"]] == ["Teradata"]
    assert "partner" in coverage["partner_consideration"]
    assert "does not claim" in coverage["partner_consideration"]
    assert session.coverage()["partner_consideration"] is None


@pytest.mark.parametrize(
    "object_type",
    [
        "glossary",
        "glossary_term",
        "term",
        "critical_data_element",
        "classification",
        "custom_attribute_template",
        "collection",
        "policy",
        "objective",
        "data_product",
        "column",
        "something_new",
    ],
)
def test_definitions_without_a_fabric_destination_are_preserved_never_tagged(
    object_type,
):
    outcome = outcome_for({"object_type": object_type})
    assert outcome["disposition"] == contract.PRESERVE
    assert "tag" not in outcome["destination"].lower()


def test_spec_mappings_differ_from_pv2fab_where_the_spec_says_so():
    # Governance domains (not collections) become Fabric domains.
    assert DEFINITION_RULES["governance_domain"][1] == contract.EXECUTE
    assert DEFINITION_RULES["collection"][1] == contract.PRESERVE
    # Only native Data Map asset tags map to Fabric tags; terms and classifications do not.
    assert RELATIONSHIP_RULES["tagged"][1] == contract.EXECUTE
    for relation in (
        "has_term",
        "related_term",
        "classified_as",
        "related_critical_data_element",
    ):
        assert RELATIONSHIP_RULES[relation][1] == contract.PRESERVE
    # Owners never become permissions.
    assert "never turned into permissions" in RELATIONSHIP_RULES["contact"][2]


def test_only_asset_domain_membership_is_an_execute_association():
    session = _inventoried()
    caps = {c["capability"]: c for c in session.coverage()["by_capability"]}
    assert caps["Domain membership"]["count"] == 2
    assert caps["Domain of terms, CDEs and data products"]["dispositions"] == {
        contract.PRESERVE: 4
    }


@pytest.mark.parametrize(
    "asset_type,source,disposition",
    [
        ("azure_sql_table", "Azure SQL Database", contract.EXECUTE),
        ("azure_sql_mi_table", "Azure SQL Managed Instance", contract.EXECUTE),
        ("mssql_table", "SQL Server", contract.EXECUTE),
        ("azure_blob_path", "Azure Blob Storage", contract.EXECUTE),
        ("azure_data_explorer_table", "Azure Data Explorer", contract.GUIDED),
        ("sap_ecc_table", "SAP ECC", contract.GUIDED),
        ("teradata_table", "Teradata", contract.GAP),
        ("azure_data_factory_pipeline", "Azure Data Factory", contract.PRESERVE),
        ("powerbi_dataset", "Power BI", contract.EXECUTE),
        ("Snowflake Table", "Snowflake", contract.EXECUTE),
        (
            "contoso_custom_thing",
            "Custom Atlas entities or unrecognized source",
            contract.PRESERVE,
        ),
        (None, "Custom Atlas entities or unrecognized source", contract.PRESERVE),
    ],
)
def test_asset_types_map_to_the_spec_source_rows(asset_type, source, disposition):
    assert source_for_type(asset_type) == source
    assert (
        outcome_for({"object_type": "asset", "source_type": asset_type})["disposition"]
        == disposition
    )


# FR-35 Reports and diagnostics --------------------------------------------------------
def test_report_distinguishes_every_operation_state():
    report = _inventoried().report()
    assert set(report["operations"]) == set(contract.OPERATION_STATES)
    markdown = render_markdown(report)
    for state in contract.OPERATION_STATES:
        assert f"| {state} |" in markdown


def test_diagnostics_exclude_tokens_credentials_and_source_payloads():
    session = _inventoried(deny_collections=True)
    diagnostics = json.dumps(export_diagnostics(session.state))
    assert session.token_provider.token not in diagnostics
    assert "not-a-real-secret" not in diagnostics
    assert "Confirmed orders" not in diagnostics  # descriptions are source content
    assert "Ignore previous instructions" not in diagnostics
    collections = [
        e
        for e in export_diagnostics(session.state)["extractions"]
        if e["entity"] == "data_map_collections"
    ]
    assert collections[0]["status"] == contract.DENIED
    assert collections[0]["error_class"] == "AUTHORIZATION"


def test_incomplete_report_does_not_claim_completeness_and_lists_recovery():
    report = _inventoried(
        deny_collections=True, fabric=fakes.FakeFabric(admin=False)
    ).report()
    assert "incomplete" in report["visibility_statement"].lower()
    scopes = {g["scope"]: g for g in report["gaps"]}
    assert "read access" in scopes["data_map_collections"]["recovery"]
    assert scopes["Create or update Fabric domains"]["status"] == contract.BLOCKED
    complete = _inventoried().report()
    assert "not a tenant-wide completeness claim" in complete["visibility_statement"]


# FR-36 Untrusted metadata -------------------------------------------------------------
def test_report_renders_untrusted_values_inert():
    session = _inventoried()
    report = session.report()
    report["purview_account"] = (
        "<img src=x onerror=alert(1)> | [link](https://evil.example.com)"
    )
    markdown = render_markdown(report)
    assert "<img" not in markdown
    assert "](https://" not in markdown
    assert "&lt;img src=x onerror=alert(1)&gt; &#124;" in markdown


# Access-only gaps are amber; real failures stay red (AC-03.2, AC-06.3) ----------------
def _inventory_status(**options):
    from tests.purview_to_fabric.test_widget import _controller, _stand_in

    widget = _stand_in()
    controller = _controller(widget, **options)
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    controller.handle({"action": "inventory"})
    return widget


def test_scopes_denied_by_permissions_only_are_an_amber_notice():
    session = _inventoried(deny_unified=True)
    coverage = session.coverage()
    vis = coverage["visibility"]
    assert not vis["complete"] and vis["severity"] == "access"
    assert {s["status"] for s in vis["incomplete_scopes"]} == {"denied"}
    # Still incomplete, never "fully covered": totals are lower bounds (AC-03.2, AC-06.3).
    assert vis["statement"].startswith("Read everything this identity can access.")
    assert "Visibility is incomplete" in vis["statement"]
    assert "Unified Catalog scope" in vis["statement"]
    assert "Global Catalog Readers" in vis["statement"]
    assert all(v is None for v in coverage["percentages"].values())
    widget = _inventory_status(deny_unified=True)
    assert widget.status["kind"] == "warning"
    assert "everything this identity can access" in widget.status["message"]
    assert widget.snapshot["status"] == "incomplete"


def test_a_real_failure_next_to_a_denial_stays_red():
    session = _inventoried(deny_unified=True, fail_bulk=True)
    vis = session.coverage()["visibility"]
    statuses = {s["status"] for s in vis["incomplete_scopes"]}
    assert "denied" in statuses and statuses - {"denied"}
    assert vis["severity"] == "error"
    assert not vis["statement"].startswith("Read everything")
    widget = _inventory_status(deny_unified=True, fail_bulk=True)
    assert widget.status["kind"] == "error"
