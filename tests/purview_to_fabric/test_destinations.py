"""Destination-map recommendations, validation and bulk-accept rules."""

import pytest

from sempy_labs.migration._purview_to_fabric import _destinations as d

DOMAINS = [
    {"id": "d-fin", "name": "Finance"},
    {"id": "d-hr", "name": "Human Resources"},
    {"id": "d-sales", "name": "Sales"},
]
WORKSPACES = [
    {"id": "w-fin-prod", "name": "fin-prod", "domainId": "d-fin", "role": "Admin"},
    {"id": "w-fin-dev", "name": "fin-dev", "domainId": "d-fin", "role": "Member"},
    {"id": "w-view", "name": "Finance Viewer", "domainId": "d-fin", "role": "Viewer"},
    {"id": "w-x", "name": "Misc", "domainId": None, "role": "Admin"},
]


@pytest.mark.parametrize(
    "name,expected",
    [
        ("FinanceDataLake-prod", (["finance", "lake"], "prod")),
        ("fin_dev", (["fin"], "dev")),
        ("Sales", (["sales"], None)),
    ],
)
def test_tokens_extract_environment(name, expected):
    toks, env = d.tokens(name)
    assert env == expected[1]
    assert toks[: len(expected[0])] == expected[0] or toks == expected[0]


def test_abbreviation_is_medium_at_best():
    rec = d.best_matches(["finance"], [{"id": "x", "name": "fin"}])
    assert rec and rec[0]["confidence"] in (d.MEDIUM, d.LOW)


def test_exact_name_is_high_and_environment_mismatch_never_above_low():
    assert d.best_matches(["Sales-prod"], [{"id": "a", "name": "sales_prod"}])[0][
        "confidence"
    ] == (d.HIGH)
    mismatch = d.best_matches(["Sales-prod"], [{"id": "a", "name": "Sales-dev"}])
    assert not mismatch or mismatch[0]["confidence"] == d.LOW


def test_recommend_prefers_domain_workspace_and_a_writable_one():
    rec = d.recommend(["Finance", "fin-prod"], DOMAINS, WORKSPACES)
    assert rec["domain"]["id"] == "d-fin"
    assert rec["workspace"]["id"] == "w-fin-prod"
    assert not rec["workspace"].get("view_only")
    # Equally good names: the one the person can write to.
    tied = [
        {"id": "v", "name": "Finance", "domainId": None, "role": "Viewer"},
        {"id": "w", "name": "finance", "domainId": None, "role": "Contributor"},
    ]
    assert d.recommend(["Finance"], [], tied)["workspace"]["id"] == "w"


def test_a_view_only_workspace_that_matches_by_name_is_recommended_with_a_note():
    # The person decides where data lands; someone with write runs it.
    ws = [
        {"id": "v", "name": "Contoso Finance", "domainId": "d-fin", "role": "Viewer"},
        {"id": "w", "name": "PV2Fab Demo", "domainId": None, "role": "Contributor"},
    ]
    rec = d.recommend(["Contoso Finance"], DOMAINS, ws)["workspace"]
    assert rec["id"] == "v" and rec["view_only"]
    assert "someone with write will need to run it" in rec["reason"]


def test_low_is_never_bulk_accepted():
    assert d.may_bulk_accept(d.HIGH)
    assert not d.may_bulk_accept(d.MEDIUM)
    assert not d.may_bulk_accept(d.LOW)
    assert not d.may_bulk_accept(None)


def test_confirmation_threshold():
    assert not d.needs_confirmation(500)
    assert d.needs_confirmation(501)


def test_validate_new_workspace_needs_name_and_capacity():
    assert d.validate({"workspace": {"new": {"name": "A"}}}) is not None
    assert d.validate({"workspace": {"new": {"name": "A", "capacity_id": "c"}}}) is None
    assert d.validate({"workspace": {"id": "w"}}) is None
    assert d.validate({}) is not None


def test_prod_dev_tie_prefers_prod_and_is_not_high():
    ws = [
        {"id": "a", "name": "Finance - Dev", "domainId": None, "role": "Admin"},
        {"id": "b", "name": "Finance - Prod", "domainId": None, "role": "Admin"},
    ]
    rec = d.recommend(["Finance"], DOMAINS, ws)
    assert rec["workspace"]["id"] == "b"
    assert rec["workspace"]["confidence"] != "high"
    assert "equally well" in rec["workspace"]["reason"]
