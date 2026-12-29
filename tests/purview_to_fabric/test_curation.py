"""Scope by curation: what nobody owns, curates or uses is recommended for deferral
(FR-89, TS-70)."""

from types import SimpleNamespace

from sempy_labs.migration._purview_to_fabric import _curation as curation
from sempy_labs.migration._purview_to_fabric import _queues as queues
from tests.purview_to_fabric import happy_path


def _card(widget):
    return next(r for r in widget.decide["worklist"]["rows"] if r["type"] == "curate")


def test_uncurated_assets_are_recommended_for_deferral_with_the_six_signals():
    ctl, widget, _ = happy_path.with_uncurated(3)
    card = _card(widget)
    assert card["tier"] == "high" and card["count"] == 3 and card["ops"] == 3
    assert [s for s, _ in card["signals"]] == [
        "desc",
        "owner",
        "label",
        "term",
        "cls",
        "usage",
    ]
    assert "data product" in card["why"] and "not counted as absent" in card["why"]
    summary = widget.decide["worklist"]["curation"]
    assert summary["ops"] == 3 and summary["of"] == 13 and summary["share"] == 23
    # The curated estate itself is not recommended.
    ops = ctl._curation_ops(card["gid"])
    keys = {ctl._ctx.ops[r["op_id"]]["source_keys"][0] for r in ops}
    assert keys == {f"data_map:asset:h-old-{i}" for i in range(3)}


def test_accepting_defers_only_by_the_person_and_undo_brings_them_back():
    ctl, widget, _ = happy_path.with_uncurated(3)
    card = _card(widget)
    ctl.handle({"action": "curation_defer", "gid": card["gid"], "digest": "stale"})
    assert widget.status["kind"] == "error"
    assert all(r["queue"] != "hidden" for r in ctl._curation_ops(card["gid"]))
    ctl.handle(
        {"action": "curation_defer", "gid": card["gid"], "digest": card["digest"]}
    )
    deferred = ctl._curation_ops(card["gid"], deferred=True)
    assert len(deferred) == 3
    assert all(r["review"]["reason"] == curation.REASON for r in deferred)
    done = _card(widget)
    assert done["done"] and done["deferred"] == 3
    ctl.handle({"action": "curation_undo", "gid": card["gid"]})
    assert not ctl._curation_ops(card["gid"], deferred=True)
    assert not _card(widget)["done"]


def test_more_than_500_need_an_explicit_confirmation(monkeypatch):
    ctl, widget, _ = happy_path.with_uncurated(1)
    card = _card(widget)
    many = [
        {"op_id": f"x{i}", "fingerprint": "f", "queue": "needs"} for i in range(501)
    ]
    monkeypatch.setattr(ctl, "_curation_ops", lambda gid, deferred=False: many)
    calls = []
    monkeypatch.setattr(ctl, "bulk", lambda data: calls.append(data))
    digest = queues.digest(many)
    ctl.handle({"action": "curation_defer", "gid": card["gid"], "digest": digest})
    assert not calls and "Confirm" in widget.status["message"]
    ctl.handle(
        {
            "action": "curation_defer",
            "gid": card["gid"],
            "digest": digest,
            "confirm": True,
        }
    )
    assert len(calls[0]["selection"]["op_ids"]) == 501


def _index(curation_by_key, twins=()):
    return SimpleNamespace(
        by_key={k: {} for k in curation_by_key},
        twins={k: ["unified_catalog:data_asset:x"] for k in twins},
        curation=lambda key: curation_by_key[key],
    )


def test_a_signal_that_cannot_be_verified_is_not_absent():
    index = _index({"a": {}, "b": {}}, twins=("b",))
    unverified = curation.unverified_signals(
        [{"entity": "data_asset_relationships", "status": "partial"}]
    )
    assert unverified == {"term", "usage"}
    assert curation.asset_signals(index, "a", unverified)["term"] is False
    assert curation.asset_signals(index, "b", unverified)["term"] is None
    rows = [
        {"op_id": "1", "kind": "create_shortcut", "source_keys": ["a"]},
        {"op_id": "2", "kind": "create_shortcut", "source_keys": ["b"]},
    ]
    verdicts = curation.classify(rows, index, unverified)
    assert [r["op_id"] for r in verdicts["uncurated"]] == ["1"]
    assert [r["op_id"] for r in verdicts["unverified"]] == ["2"]


def test_any_one_signal_keeps_an_asset_in_scope():
    for code in ("desc", "owner", "label", "tag", "term", "cls", "product"):
        index = _index({"a": {code: ["x"]}})
        rows = [{"op_id": "1", "kind": "create_mirror", "source_keys": ["a"]}]
        assert curation.classify(rows, index, set())["curated"], code
