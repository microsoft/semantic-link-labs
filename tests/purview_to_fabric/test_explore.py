"""Plan > Explore (UX v3): lens trees, node cards, item rows and matching selections."""

from tests.purview_to_fabric import happy_path as hp


def _open(ctl, **params):
    base = {
        "action": "objects",
        "lens": "source",
        "mode": "changes",
        "src": "",
        "dest": "",
        "ckind": "",
        "concept_only": "",
        "status": "",
        "outcome": "",
        "offset": 0,
    }
    base.update(params)
    ctl.handle(base)


def test_each_lens_accounts_for_every_change():
    ctl, widget, _ = hp.controller()
    _open(ctl, lens="source")
    page = widget.objects
    nodes = page["xtree"]["nodes"]
    assert sum(n["count"] for n in nodes) == page["xtree"]["total"] == len(ctl.rows)
    # A collection's accounts add up to no more than the collection.
    sales = next(n for n in nodes if n["n"] == "Sales")
    assert sales["kids"] and sum(k["count"] for k in sales["kids"]) <= sales["count"]
    assert page["card"]["type"] == "root" and page["card"]["changes"] == len(ctl.rows)
    _open(ctl, lens="destination")
    assert sum(n["count"] for n in widget.objects["xtree"]["nodes"]) == len(ctl.rows)
    _open(ctl, lens="concept", concept_only="1")
    concept = widget.objects
    # By concept counts only governance changes, on the card and in the list.
    assert concept["card"]["changes"] == concept["rows_total"] < len(ctl.rows)
    assert concept["xtree"]["nodes"][-1]["id"] == "kept"


def test_a_source_node_filters_the_list_and_carries_its_mapping():
    ctl, widget, _ = hp.controller()
    _open(ctl, lens="source")
    sales = next(n for n in widget.objects["xtree"]["nodes"] if n["n"] == "Sales")
    _open(ctl, lens="source", src=sales["id"])
    page = widget.objects
    assert page["rows_total"] == sales["count"]
    card = page["card"]
    assert card["type"] == "source" and card["gid"] == sales["id"]
    assert [p["n"] for p in card["where"]] == ["Sales", "Sales", "lh_sales"]
    # Items expand to their own changes.
    _open(ctl, lens="source", src=sales["id"], mode="objects", status="landing")
    items = widget.objects["rows"]
    assert items and all(r["item"] and r["changes_n"] >= 1 for r in items)
    assert sum(1 for r in items if r["changes_n"] > 1)


def test_select_all_matching_is_refused_once_the_list_changed():
    ctl, widget, _ = hp.controller()
    _open(ctl, lens="source", outcome="needs")
    ctl.handle({"action": "explore_match", "xseq": 7})
    match = widget.objects["match"]
    assert match["seq"] == 7
    assert match["count"] == widget.objects["rows_total"] > 0
    scope = {k: match[k] for k in ("params", "count", "digest")}
    rows, problem = ctl.explore_selection_rows(scope)
    assert len(rows) == match["count"] and problem is None
    rows, problem = ctl.explore_selection_rows(dict(scope, count=match["count"] + 1))
    assert rows is None and "changed" in problem


def test_bulk_and_assign_take_an_explore_selection():
    ctl, widget, _ = hp.controller()
    _open(ctl, lens="source", outcome="needs")
    ctl.handle({"action": "explore_match", "xseq": 1})
    match = widget.objects["match"]
    selection = {"explore": {k: match[k] for k in ("params", "count", "digest")}}
    ctl.handle({"action": "explore_options", "selection": selection, "xseq": 2})
    decide = widget.objects["decide"]
    assert decide["count"] == match["count"] and decide["outcomes"]["needs"]
    picked = [r["op_id"] for r in ctl.explore_selection_rows(selection["explore"])[0]]
    ctl.handle(
        {
            "action": "bulk",
            "op": "defer",
            "selection": selection,
            "undo_key": "u1",
        }
    )
    assert widget.status["kind"] == "success"
    deferred = {r["op_id"] for r in ctl.rows if r["queue"] == "hidden"}
    assert set(picked) <= deferred
    # A stale "all matching" selection is refused; picked changes can be assigned.
    ctl.handle(
        {
            "action": "organize",
            "field": "assign",
            "actor": "Ren",
            "selection": selection,
        }
    )
    assert widget.status["kind"] == "error"
    ctl.handle(
        {
            "action": "organize",
            "field": "assign",
            "actor": "Ren",
            "selection": {"op_ids": picked[:2]},
        }
    )
    assert "Assignment recorded" in widget.status["message"]


def test_recommend_records_only_open_changes_with_a_recommendation():
    ctl, widget, _ = hp.controller()
    done = [r["op_id"] for r in ctl.rows if r["status"] == "ready"][:1]
    ctl.handle({"action": "bulk", "op": "recommend", "selection": {"op_ids": done}})
    assert widget.status["kind"] == "error"
    assert "recommendation" in widget.status["message"]


def test_a_rule_can_be_drafted_from_the_selection():
    ctl, widget, _ = hp.controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    picked = [r["op_id"] for r in ctl.rows if r["kind"] == ctl.rows[0]["kind"]]
    ctl.handle(
        {
            "action": "policy_rule_from",
            "selection": {"op_ids": picked},
            "label": "selected",
        }
    )
    assert ctl.widget.policy.get("new_rule")


def test_the_item_list_and_the_root_card_count_the_same_changes():
    """Training findings (r4-explore): the item pager said 27 changes, the root card 28.
    Changes on no item (domains, their roles, tags) are named next to the item total."""

    ctl, widget, _ = hp.controller()
    _open(ctl, lens="source", mode="objects")
    page = widget.objects
    elsewhere = page["changes_elsewhere"]
    assert elsewhere > 0
    assert page["changes_total"] + elsewhere == page["card"]["changes"] == len(ctl.rows)
    sales = next(n for n in page["xtree"]["nodes"] if n["n"] == "Sales")
    _open(ctl, lens="source", mode="objects", src=sales["id"])
    assert (
        "changes_elsewhere" not in widget.objects
    )  # a filtered list has its own total
