"""Explicit non-goal: glossaries, terms, classifications, data products and CDEs are
deferred ("coming later") and become no Fabric item by any path (AC-84.6, TS-68)."""

from tests.purview_to_fabric import happy_path

DEFERRED_TYPES = {
    "glossary",
    "glossary_term",
    "glossary_category",
    "classification",
    "data_product",
    "critical_data_element",
}


def _deferred_keys(session):
    snapshot = session.state.latest_snapshot()
    return {
        o["object_key"]
        for o in session.state.records(
            "source_objects", snapshot_id=snapshot["snapshot_id"]
        )
        if o["object_type"] in DEFERRED_TYPES
    }, {
        str(o.get("name") or "").casefold()
        for o in session.state.records(
            "source_objects", snapshot_id=snapshot["snapshot_id"]
        )
        if o["object_type"] in DEFERRED_TYPES
    }


def assert_nothing_projected(session):
    keys, names = _deferred_keys(session)
    assert keys, "the estate has deferred concepts to check"
    for op in session.plan()["operations"]:
        assert not set(op.get("source_keys") or []) & keys, op["op_id"]
        kind = op["kind"]
        assert not kind.endswith("_app") and not kind.startswith("create_app")
        assert not any(w in kind for w in ("product", "glossary", "classif", "cde"))
        if kind in ("create_tag", "reuse_tag"):
            assert str(op["destination"].get("name") or "").casefold() not in names


def test_the_happy_estate_projects_no_deferred_concept():
    ctl, widget, _ = happy_path.controller()
    assert_nothing_projected(ctl.session)
    # Each kind shows as Deferred, coming later, with a Defer card.
    kinds = {
        r["kind"] for r in widget.decide["worklist"]["rows"] if r["type"] == "defer"
    }
    assert {"glossary_terms", "classifications", "data_products"} <= kinds


def test_accepting_every_defer_card_and_recommendation_projects_nothing():
    ctl, widget, _ = happy_path.controller()
    for row in list(widget.decide["worklist"]["rows"]):
        if row["type"] == "defer":
            ctl.handle({"action": "concept_defer", "kind": row["kind"]})
    assert_nothing_projected(ctl.session)
