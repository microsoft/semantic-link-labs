"""Gap-dominated estate (FR-06, FR-51): what has no Fabric landing path stays explicit.

A 5,000-asset estate in which most assets come from sources the spec's
source-coverage table lists as "Preserve only" (Teradata, Db2, Tableau, MongoDB,
HDFS, Salesforce: disposition Gap), unrecognized third-party types (Informatica:
Preserve/defer), Hive tables without an approved backing storage path and SAP ECC
(Guided), with a small landable remainder. Coverage must keep every outcome and
its denominator explicit (AC-06.1, AC-06.3), critical gaps must surface partner
consideration without claiming complete Fabric replacement (AC-06.4), planning
must never propose executing a gap, and the retirement checklist must list the
gaps without declaring readiness (AC-51.1, AC-51.3..AC-51.5).
"""

import re

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._planning import (
    GUIDED,
    NEEDS_DECISION,
    READY,
)
from sempy_labs.migration._purview_to_fabric._report import render_markdown
from tests.purview_to_fabric.estate import (
    ASSET_TYPES,
    GAP_MIX,
    build_estate,
    make_estate_session,
)

ASSETS = 5_000
GAP_SOURCES = {
    t.source
    for t in ASSET_TYPES.values()
    if t.type_name in GAP_MIX and t.disposition == contract.GAP
}


def _estate(assets=ASSETS, **options):
    return build_estate(
        assets, mix=GAP_MIX, columns_every=10, glossary_term_hits=5, **options
    )


def _inventoried(estate):
    session, http = make_estate_session(estate)
    session.connect()
    session.preflight()
    session.inventory()
    return session, http


@pytest.fixture(scope="module")
def gap():
    """One inventoried and planned estate shared by the read-only tests."""

    estate = _estate()
    session, http = _inventoried(estate)
    return estate, session, http, session.coverage(), session.plan()


def _assets_by_source(estate):
    counts = {}
    for name, count in estate.type_counts.items():
        source = ASSET_TYPES[name].source
        counts[source] = counts.get(source, 0) + count
    return counts


# AC-06.1, AC-06.3: one outcome per object, over an explicit denominator -------------------
def test_every_object_has_one_outcome_over_the_stated_total(gap):
    estate, _, _, coverage, _ = gap

    assert coverage["visibility"]["complete"]
    assert coverage["total_objects"] == estate.expected_total
    assert not coverage["total_is_lower_bound"]
    assert coverage["by_disposition"] == estate.expected_by_disposition
    assert set(coverage["by_disposition"]) == set(contract.DISPOSITIONS)
    # Execute, Guided, Preserve/defer, Gap and Stretch partition the total exactly.
    assert sum(coverage["by_disposition"].values()) == coverage["total_objects"]
    # Gaps dominate the estate's assets, and every share uses the stated total.
    assert coverage["by_disposition"][contract.GAP] > ASSETS / 2
    for disposition, count in coverage["by_disposition"].items():
        assert coverage["percentages"][disposition] == round(
            100.0 * count / coverage["total_objects"], 1
        )
    assert sum(coverage["percentages"].values()) == pytest.approx(100, abs=0.3)
    assert coverage["percentage_note"] is None


def test_each_source_keeps_its_spec_outcome_and_asset_count(gap):
    estate, _, _, coverage, _ = gap
    spec = {t.source: t.disposition for t in ASSET_TYPES.values()}

    rows = {s["source"]: s for s in coverage["by_source"]}
    assert {k: r["assets"] for k, r in rows.items()} == _assets_by_source(estate)
    for source, row in rows.items():
        assert row["disposition"] == spec[source]
        if row["disposition"] == contract.GAP:
            assert row["destination"] == "Preserve only"
    # Each asset row carries exactly one outcome, and gap assets never claim a landing.
    assert len({a["object_key"] for a in coverage["assets"]}) == estate.assets
    gap_keys = set(estate.keys_of("gap"))
    assert {
        a["disposition"] for a in coverage["assets"] if a["object_key"] in gap_keys
    } == {contract.GAP}


def test_partial_visibility_makes_the_denominator_unknown_not_smaller():
    """AC-06.3: a denied scope leaves totals as lower bounds and every share undefined."""

    estate = _estate(deny=("/account/collections",))
    session, _ = _inventoried(estate)
    coverage = session.coverage()

    assert not coverage["visibility"]["complete"]
    assert coverage["total_is_lower_bound"]
    assert (
        coverage["total_objects"]
        == estate.expected_total - estate.expected_objects["collection"]
    )
    assert set(coverage["percentages"].values()) == {None}
    assert "unknown" in coverage["percentage_note"]
    markdown = render_markdown(session.report())
    assert (
        f"| {contract.GAP} | {coverage['by_disposition'][contract.GAP]}+ | undefined |"
        in markdown
    )
    assert "%" not in _coverage_section(markdown)


# AC-06.4: critical gaps and partner consideration ----------------------------------------------
def test_critical_gaps_show_partner_consideration_without_a_replacement_claim(gap):
    estate, session, _, _, _ = gap
    counts = _assets_by_source(estate)

    coverage = session.coverage(
        critical_sources=["Teradata", "Tableau", "Azure SQL Database", "SAP ECC"]
    )
    # Only designated sources without a validated landing path are critical gaps.
    assert {g["source"]: g["assets"] for g in coverage["critical_gaps"]} == {
        "Teradata": counts["Teradata"],
        "Tableau": counts["Tableau"],
    }
    text = coverage["partner_consideration"]
    assert "partner catalog" in text
    assert "does not claim Fabric replaces them completely" in text
    assert "OQ-03" in text  # the threshold policy stays open
    # A suggestion to consider, never a verdict that a partner (or Fabric) replaces Purview.
    assert not re.search(
        r"\b(must|should) (use|adopt)\b|\brecommend", text, re.IGNORECASE
    )

    assert session.coverage()["partner_consideration"] is None
    landable = session.coverage(critical_sources=["Azure SQL Database", "SAP ECC"])
    assert landable["critical_gaps"] == [] and landable["partner_consideration"] is None


def test_critical_priority_on_gap_assets_surfaces_partner_consideration():
    estate = _estate(assets=500)  # the behaviour does not depend on size
    session, _ = _inventoried(estate)
    teradata = estate.keys_of_type("teradata_table")[:3]
    session.set_priority(teradata, "critical", rationale="Finance close depends on it")

    flagged = {
        g["source"] for g in session.retirement_readiness()["gaps"] if g["critical"]
    }
    assert flagged == {"Teradata"}
    coverage = session.coverage()
    assert [g["source"] for g in coverage["critical_gaps"]] == ["Teradata"]
    assert coverage["partner_consideration"]


# FR-09: nothing executes for a gap ---------------------------------------------------------------
def test_no_operation_executes_anything_for_an_asset_without_a_landing_path(gap):
    estate, _, _, _, plan = gap
    by_key = {}
    for op in plan["operations"]:
        for key in op["source_keys"]:
            by_key.setdefault(key, []).append(op)

    no_path = set(estate.keys_of("gap")) | set(
        estate.keys_of_type("informatica_mapping")
    )
    assert not no_path & set(by_key)
    # A Hive table waits for a customer-approved backing path; none is inferred.
    for key in estate.keys_of_type("hive_table"):
        (op,) = by_key[key]
        assert op["kind"] == "create_shortcut" and op["status"] == NEEDS_DECISION
        assert any("backing storage path" in b for b in op["blockers"])
    # SAP ECC is guided: done by a person outside the tool, never executed.
    for key in estate.keys_of_type("sap_ecc_table"):
        (op,) = by_key[key]
        assert (op["kind"], op["status"], op["disposition"]) == (
            "guided_landing",
            GUIDED,
            contract.GUIDED,
        )
    # Only Fabric-native items and definitions (domains) have ready operations.
    fabric = set(estate.keys_of("fabric"))
    ready = {
        k
        for op in plan["operations"]
        if op["status"] == READY
        for k in op["source_keys"]
    }
    assert ready and all(k in fabric or ":asset:" not in k for k in ready)


# FR-51: retirement readiness --------------------------------------------------------------------
def test_readiness_lists_every_gap_and_never_declares_retirement(gap):
    estate, session, http, _, _ = gap
    counts = _assets_by_source(estate)
    writes = len(estate.fabric.writes)

    readiness = session.retirement_readiness()
    # AC-51.1: each gap appears with its known scope.
    assert {g["source"]: g["assets"] for g in readiness["gaps"]} == {
        s: counts[s] for s in GAP_SOURCES
    }
    assert readiness["source"]["complete"]
    assert readiness["outstanding"]  # landings wait for decisions; nothing is hidden
    # AC-51.3: no evidence means unknown, never passed or absent.
    assert {c["status"] for c in readiness["continuity"]} == {"unknown"}
    # AC-51.4: no verdict, whatever the task state.
    statement = readiness["statement"]
    assert "does not assess tenant-wide completeness" in statement
    assert "continuity of security" in statement
    assert "not approval to retire Purview" in statement
    assert not [k for k in readiness if re.search("retire|safe|verdict|approv", k)]
    markdown = session.readiness_markdown()
    for source in GAP_SOURCES:
        assert f"| {source} | {counts[source]} | no |" in markdown
    assert "not approval to retire Purview" in markdown
    # AC-51.5: generating it changes nothing in Purview or Fabric.
    assert http.mutating_calls() == []
    assert len(estate.fabric.writes) == writes


# FR-35: the report renders the same numbers ---------------------------------------------------
def _coverage_section(markdown):
    return markdown.split("## Coverage", 1)[1].split("## Operations", 1)[0]


def test_report_renders_coverage_with_its_denominator(gap):
    _, session, _, coverage, _ = gap
    markdown = render_markdown(session.report())

    rows = re.findall(
        r"^\| ([^|]+) \| (\d+) \| ([\d.]+)% \|$", _coverage_section(markdown), re.M
    )
    assert {d: int(n) for d, n, _ in rows} == coverage["by_disposition"]
    total = sum(int(n) for _, n, _ in rows)
    assert total == coverage["total_objects"]
    for disposition, count, share in rows:
        assert float(share) == round(100.0 * int(count) / total, 1)
    assert "not a tenant-wide completeness claim" in markdown
