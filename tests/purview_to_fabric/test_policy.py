"""Policy and profiles (FR-92, FR-93): validation, matching, precedence, the engine's
overlay of derived decisions, the single policy approve, and the NFR-10 budget."""

import os
import time
import tracemalloc
from copy import deepcopy
from types import SimpleNamespace

import pytest

from sempy_labs.migration._purview_to_fabric import _policy as policy
from sempy_labs.migration._purview_to_fabric._planning import Decisions
from tests.purview_to_fabric import happy_path as hp


def _older_builtin_policy():
    """A signed pre-owners/access snapshot, with a person's edits and own rule."""

    from sempy_labs.migration._purview_to_fabric import _contract as contract

    value = deepcopy(policy.adopt("microsoft-default"))
    stored = value["profile"]["snapshot"]
    stored["mappings"].pop("access_roles", None)
    stored["mappings"]["concepts"].pop("owners", None)
    value["profile"]["hash"] = contract.payload_hash(stored)[:16]
    value["edits"] = {"reuse-same-named-domain": {"enabled": False}}
    value["user_rules"] = [policy.validate_rule(_rule(id="my-old-rule", outcome="ask"))]
    return value


def test_older_builtin_snapshot_survives_new_mapping_defaults():
    """A valid old signature is checked before today's normalization adds fields."""

    value = _older_builtin_policy()
    before = deepcopy(value)
    assert (
        policy.validate(value["profile"]["snapshot"])["hash"]
        != value["profile"]["hash"]
    )
    compiled = policy.Policy(value)
    assert (
        compiled.profile["rules"]
        == policy.validate(value["profile"]["snapshot"])["rules"]
    )
    assert not next(r for r in compiled.rules if r["id"] == "reuse-same-named-domain")[
        "enabled"
    ]
    assert any(r["id"] == "my-old-rule" for r in compiled.rules)
    assert value == before
    assert policy.update_of(value["profile"])

    ctl, _, fabric = hp.controller()
    ctl.session.save_policy(value)
    ctl, widget, _ = hp.controller(store=ctl.session.store, fabric=fabric)
    ctl.handle({"action": "policy_view"})
    assert widget.policy["adopted"] and not widget.policy["problem"]
    assert widget.policy["update"] and widget.policy["rules"]
    ctl.handle({"action": "policy_update_preview"})
    assert widget.policy["update_diff"] is not None
    assert ctl.session.policy_value() == before


def test_old_builtin_reference_without_snapshot_uses_current_profile_keeps_edits():
    """Legacy references cannot brick a migration and still offer the update review."""

    value = _older_builtin_policy()
    value["profile"].pop("snapshot")
    clean = policy.validate_policy(value)
    assert policy.Policy(clean).profile == policy.get_profile("microsoft-default")
    assert clean["edits"] == value["edits"]
    assert clean["user_rules"][0]["id"] == "my-old-rule"
    assert policy.update_of(clean["profile"])


@pytest.mark.parametrize("profile_id", ["microsoft-default", "custom-profile"])
def test_tampered_snapshot_is_not_mistaken_for_a_package_upgrade(profile_id):
    """Changing signed content is different from normalization adding defaults."""

    from sempy_labs.migration._purview_to_fabric import _contract as contract

    value = _older_builtin_policy()
    ref = value["profile"]
    ref["id"] = ref["snapshot"]["id"] = profile_id
    ref["hash"] = contract.payload_hash(ref["snapshot"])[:16]
    ref["snapshot"]["rules"][0]["title"] += " modified"
    with pytest.raises(policy.PolicyError, match="pinned hash"):
        policy.pinned(ref)


@pytest.mark.parametrize("empty_instead_of_failure", [False, True])
def test_questions_never_complete_with_6728_needs_you_changes(
    monkeypatch, empty_instead_of_failure
):
    """A failed or inconsistent Worklist keeps the plan-derived Needs you count."""

    ctl, widget, _ = hp.controller()
    seed = next(r for r in ctl.rows if r["status"] == "needs_decision")
    ready = next(r for r in ctl.rows if r["status"] == "ready")
    ctl.rows = [
        dict(seed, op_id=f"needs-{n}", source_qn=f"source-{n % 61}")
        for n in range(6728)
    ] + [dict(ready, op_id=f"ready-{n}") for n in range(543)]

    def broken():
        if empty_instead_of_failure:
            return {"left": 0, "rows": []}
        raise policy.PolicyError(["An unavailable policy"])

    monkeypatch.setattr(ctl, "_worklist", broken)
    ctl._publish_groups()
    worklist = widget.decide["worklist"]
    assert worklist["changes"] == 6728
    assert worklist["left"] > 0
    assert worklist["problem"]
    assert worklist["items"] == 7271
    assert worklist["items_resolved"] == 543


def test_policy_document_opens_without_loading_or_building_a_plan(monkeypatch):
    """A restart can show the saved rules before any plan or reach is available."""

    ctl, widget, _ = hp.restarted_with_policy()
    assert not widget.plan

    def unexpected_plan(*args, **kwargs):
        pytest.fail("Opening Policy must not load or build a plan")

    monkeypatch.setattr(ctl.session, "plan", unexpected_plan)
    monkeypatch.setattr(ctl.session, "saved_plan", unexpected_plan)
    ctl.handle({"action": "policy_view"})
    assert widget.policy["adopted"]
    assert widget.policy["profile"]["id"] == "microsoft-default"
    assert widget.policy["rules"]
    assert widget.policy["reach_pending"]
    assert widget.policy["counts"] == {}
    assert not widget.plan


def _rule(**fields):
    base = {"id": "r-one", "title": "A rule", "outcome": "settle", "when": {}}
    base.update(fields)
    return base


def _profile(rules, **fields):
    data = {
        "schema": policy.SCHEMA,
        "id": "test-profile",
        "name": "Test",
        "version": "1.0.0",
        "rules": rules,
    }
    data.update(fields)
    return data


class _Person:
    """The person's own decisions: ``{(subject, aspect): value}``."""

    def __init__(self, values=None):
        self.values = values or {}

    def record(self, subject, aspect):
        if (subject, aspect) not in self.values:
            return None
        return {"destination": {"value": self.values[(subject, aspect)]}}

    def get(self, subject, aspect, default=None):
        return self.values.get((subject, aspect), default)


def _ctx(assets=None):
    planner = SimpleNamespace(assets=assets or {}, by_key=assets or {})
    return policy.FactContext(planner, labels=[], now=0)


def _op(op_id, kind="create_domain", **fields):
    op = {
        "op_id": op_id,
        "kind": kind,
        "status": "ready",
        "included": True,
        "depends_on": [],
        "source_keys": [],
        "choices": [],
        "choice_aspect": None,
    }
    op.update(fields)
    return op


def _evaluate(rules, ops, person=None, mine=None):
    profile = policy.validate(_profile(rules))
    value = {"profile": None, "edits": {}, "user_rules": mine or [], "mappings": {}}
    compiled = policy.Policy(value, profile=profile)
    return policy.evaluate(compiled, ops, _ctx(), person or _Person())


# -- profiles ---------------------------------------------------------------------------
def test_shipped_profiles_validate_and_defer_data_products():
    """AC-92.15, AC-92.20: every shipped profile validates and defers data products."""

    found = policy.profiles()
    assert found[0]["id"] == "microsoft-default"
    for summary in found:
        profile = policy.get_profile(summary["id"])
        rules = [r for r in profile["rules"] if r["enabled"]]
        products = [
            r
            for r in rules
            if r["when"].get("concept") == "data_product"
            or "data_product" in (r["when"].get("concept") or [])
        ]
        assert products and all(r["outcome"] == "defer" for r in products)
        assert profile["mappings"]["concepts"]["data_product"]["to"] == "defer"


def test_shipped_profiles_never_settle_grants_or_default_labels():
    """FR-88, AC-92.17: a domain admin grant, a default label and certifiers are never
    settled by a shipped profile."""

    for summary in policy.profiles():
        for rule in policy.get_profile(summary["id"])["rules"]:
            types = rule["when"].get("type")
            types = types if isinstance(types, list) else [types]
            if set(types) & {
                "domain_admins",
                "domain_default_label",
                "domain_certifiers",
            }:
                assert rule["outcome"] != "settle", rule["id"]


def test_invalid_profile_lists_every_reason():
    """AC-92.3, AC-92.15: unknown facts, operators (no regex), actions and placeholders,
    a bad version and a deciding rule on status are all named; nothing is adopted."""

    with pytest.raises(policy.PolicyError) as caught:
        policy.validate(
            _profile(
                [
                    _rule(id="a-1", when={"colour": "red"}),
                    _rule(id="a-2", when={"name": {"regex": "^tmp"}}),
                    _rule(id="a-3", then={"launch": True}),
                    _rule(id="a-4", then={"destination": {"workspace": "ws-{planet}"}}),
                    _rule(
                        id="a-5",
                        when={"status": "ready"},
                        then={"accept": "recommendation"},
                    ),
                ],
                version="1.0",
            )
        )
    text = "; ".join(caught.value.reasons)
    for expected in (
        "unknown fact 'colour'",
        "regular expressions are not supported",
        "unknown action(s) launch",
        "unknown placeholder {planet}",
        "cannot match on 'status'",
        "'version' is MAJOR.MINOR.PATCH",
    ):
        assert expected in text


def test_profile_size_limit():
    with pytest.raises(policy.PolicyError, match="at most 256 KB"):
        policy.parse("x" * (policy.MAX_PROFILE_BYTES + 1))


def test_export_and_import_round_trip():
    """AC-92.15: an export holds the policy only and imports as the person's rules."""

    compiled = policy.Policy(policy.adopt("microsoft-default"))
    text = policy.export(compiled, name="Contoso")
    assert "tenant" not in text.casefold()
    value = policy.import_profile(text)
    assert value["imported"]["name"] == "Contoso"
    assert len(value["user_rules"]) == len(compiled.rules)
    policy.validate_policy(value)


# -- matching -----------------------------------------------------------------------------
@pytest.mark.parametrize(
    "spec",
    [True, False, "x", ["x"], {"not": True}, {"not": "x"}, {"min": 1}, {"glob": "*"}],
)
def test_unknown_fact_never_matches(spec):
    """AC-92.11: an unknown fact holds no condition, a negation included."""

    rule = policy._effective(
        policy.validate_rule(_rule(when={"curated": spec})), "profile", 0, {}
    )
    assert not policy.matches(rule, {"curated": None})


def test_operators():
    rule = policy._effective(
        policy.validate_rule(
            _rule(
                when={
                    "name": {"tokens": ["tmp", "scratch"]},
                    "collection_path": {"glob": "sales/*"},
                    "age_days": {"min": 30, "max": 90},
                }
            )
        ),
        "profile",
        0,
        {},
    )
    good = {"name": "orders_tmp_2024", "collection_path": "Sales/EU", "age_days": 45}
    assert policy.matches(rule, good)
    assert not policy.matches(rule, dict(good, name="temporal"))
    assert not policy.matches(rule, dict(good, age_days=120))
    assert not policy.matches(rule, dict(good, collection_path="Finance/EU"))


# -- precedence ---------------------------------------------------------------------------
def _reuse_op():
    return _op(
        "domain|d1",
        choice_aspect="reuse",
        choices=[
            {"value": "f1", "label": "Reuse existing domain 'Sales' (f1)"},
            {"value": "defer", "label": "Keep preserved (defer)"},
        ],
    )


def test_person_decision_is_an_exception():
    """AC-92.4 (1): the person's own decision on the aspect wins; the rule leaves it."""

    rules = [_rule(when={"type": "domain"}, then={"accept": "recommendation"})]
    ev = _evaluate(rules, [_reuse_op()], _Person({("domain|d1", "reuse"): "defer"}))
    assert ev.overlay == {}
    assert ev.stats["r-one"]["exceptions"] == 1
    ev = _evaluate(rules, [_reuse_op()])
    assert ev.overlay[("domain|d1", "reuse")]["destination"]["value"] == "f1"
    assert ev.outcomes["domain|d1"]["outcome"] == "settle"


def test_my_rule_beats_profile_rule_and_conflicts_are_reported():
    """AC-92.4: the person's rules first; same rank, different values: the earlier
    applies and the conflict is listed."""

    op = _reuse_op()
    profile_rule = _rule(
        id="p-reuse", when={"type": "domain"}, then={"accept": "recommendation"}
    )
    mine = [
        _rule(
            id="m-defer", when={"type": "domain"}, then={"choice": {"value": "defer"}}
        )
    ]
    ev = _evaluate([profile_rule], [op], mine=mine)
    assert ev.overlay[("domain|d1", "reuse")]["destination"]["value"] == "defer"
    assert (
        ev.overlay[("domain|d1", "reuse")]["provenance"]["policy"]["rule"] == "m-defer"
    )
    twins = [
        _rule(id="first", when={"type": "domain"}, then={"choice": {"value": "f1"}}),
        _rule(
            id="second", when={"type": "domain"}, then={"choice": {"value": "defer"}}
        ),
    ]
    ev = _evaluate(twins, [op])
    assert ev.overlay[("domain|d1", "reuse")]["destination"]["value"] == "f1"
    assert ev.conflicts == [
        {"subject": "domain|d1", "aspect": "reuse", "kept": "first", "rule": "second"}
    ]


def test_priority_then_specificity():
    op = _reuse_op()
    rules = [
        _rule(
            id="broad",
            priority=1,
            when={"type": "domain"},
            then={"choice": {"value": "defer"}},
        ),
        _rule(
            id="narrow",
            priority=1,
            when={"type": "domain", "aspect": "reuse"},
            then={"choice": {"value": "f1"}},
        ),
    ]
    ev = _evaluate(rules, [op])
    assert (
        ev.overlay[("domain|d1", "reuse")]["provenance"]["policy"]["rule"] == "narrow"
    )
    rules[0]["priority"] = 5
    ev = _evaluate(rules, [op])
    assert ev.overlay[("domain|d1", "reuse")]["provenance"]["policy"]["rule"] == "broad"


def test_safety_ask_beats_settle_from_any_layer():
    """AC-92.4: a safety ask beats a settle, even from the person's own rules; a plain
    ask from the profile does not beat the person's settle."""

    op = _op("domain|d1")
    ask = _rule(id="hc", outcome="ask", safety=True, when={"type": "domain"})
    settle = [_rule(id="mine", when={"type": "domain"})]
    assert _evaluate([ask], [op], mine=settle).outcomes["domain|d1"]["outcome"] == "ask"
    plain = _rule(id="plain", outcome="ask", when={"type": "domain"})
    assert (
        _evaluate([plain], [op], mine=settle).outcomes["domain|d1"]["outcome"]
        == "settle"
    )


def test_settled_needs_dependencies_and_adds_ready_ones():
    """AC-92.6: a settled op whose ready dependency no rule asks about brings it along
    (counted); an ask dependency keeps it from being settled."""

    ops = [
        _op("ws", kind="create_workspace"),
        _op("sc", kind="create_shortcut", depends_on=["ws"]),
    ]
    rules = [_rule(id="sc-rule", when={"type": "shortcut"})]
    ev = _evaluate(rules, ops)
    policy.annotate(ops, ev, _Person())
    digest = policy.settled_digest(ops)
    assert digest["op_ids"] == ["sc", "ws"] and digest["dependencies"] == 1
    rules.append(_rule(id="ask-ws", outcome="ask", when={"type": "workspace"}))
    ev = _evaluate(rules, ops)
    policy.annotate(ops, ev, _Person())
    assert not ops[1]["policy"]["settled"]
    assert "waits for" in ops[1]["policy"]["waiting"]
    assert policy.settled_digest(ops)["count"] == 0


def test_facts_of_several_sources_combine():
    """A mirrored database is empty only when all its tables are."""

    assets = {
        "a": {"object_key": "a", "payload": {"attributes": {"tableRows": 0}}},
        "b": {"object_key": "b", "payload": {"attributes": {"tableRows": 12}}},
    }
    ctx = _ctx(assets)
    ctx.need = frozenset(policy.FACTS)
    facts = policy.op_facts(_op("m", kind="create_mirror", source_keys=["a", "b"]), ctx)
    assert facts["empty"] is False
    one = policy.op_facts(_op("one", kind="create_mirror", source_keys=["a"]), ctx)
    assert one["empty"] is True


def test_hide_rule_records_review_with_source_hashes():
    op = _op("sc", kind="create_shortcut", source_hashes=["h1"])
    ev = _evaluate([_rule(outcome="hide", when={"type": "shortcut"})], [op])
    value = ev.overlay[("sc", "review")]["destination"]["value"]
    assert value["status"] == "excluded" and value["by_policy"] == "r-one"
    assert value["source_hashes"] == ["h1"]


# -- the engine ----------------------------------------------------------------------------
def _settled(plan):
    return [
        o["op_id"] for o in plan["operations"] if (o.get("policy") or {}).get("settled")
    ]


def test_no_policy_plans_as_before():
    """AC-92.1: with no profile adopted nothing changes."""

    ctl, _, _ = hp.controller()
    plan = ctl.session.plan()
    assert not any("policy" in op for op in plan["operations"])
    assert ctl.session.policy() is None
    assert ctl.session.policy_summary()["adopted"] is False


def test_adopt_default_profile_decides_and_explains():
    """AC-92.4, AC-92.9: rules decide (virtual records with provenance), the plan's
    operations say which rule decided them, and the policy is one decision."""

    ctl, _, _ = hp.controller()
    session = ctl.session
    before = session.plan()
    plan = session.adopt_profile("microsoft-default")
    reuse = next(op for op in plan["operations"] if op["kind"] == "reuse_domain")
    assert reuse["policy"]["rule"] == "reuse-same-named-domain"
    assert reuse["policy"]["settled"] is True
    assert reuse["policy"]["profile"] == "microsoft-default@1.1.0"
    record = Decisions(session.state).record(reuse["op_id"], "reuse")
    assert record["virtual"] and record["provenance"]["policy"]["rule"] == (
        "reuse-same-named-domain"
    )
    # The person's own decisions hold no derived record.
    assert (
        Decisions(session.state, policy=False).record(reuse["op_id"], "reuse") is None
    )
    policies = [
        d for d in session.state.records("decisions") if d["choice"] == policy.ASPECT
    ]
    assert len(policies) == 1
    assert len(before["operations"]) <= len(plan["operations"]) + 2
    summary = session.policy_summary()
    counts = summary["counts"]
    assert sum(counts[k] for k in policy.BUCKETS) == len(plan["operations"])
    ev = session.policy_evaluation()
    assert "concept|glossary_term" in ev.concepts
    assert any(c["id"] == "classic-glossary" for c in summary["checks"])


def test_make_exception_and_reset_to_policy():
    ctl, _, _ = hp.controller()
    session = ctl.session
    plan = session.adopt_profile("microsoft-default")
    reuse = next(op for op in plan["operations"] if op["kind"] == "reuse_domain")
    plan = session.make_exception(reuse["op_id"], "reuse", "defer")
    op = next(o for o in plan["operations"] if o["op_id"] == reuse["op_id"])
    assert op["status"] == "deferred" and op.get("policy") is None
    plan = session.reset_to_policy(reuse["op_id"], "reuse")
    op = next(o for o in plan["operations"] if o["op_id"] == reuse["op_id"])
    assert op["kind"] == "reuse_domain" and op["policy"]["settled"]
    plan = session.make_exception(reuse["op_id"])
    op = next(o for o in plan["operations"] if o["op_id"] == reuse["op_id"])
    assert op["policy"]["exception"] == "mine" and not op["policy"]["settled"]


def test_approve_settled_exact_set():
    """AC-92.6: the single approve covers the shown set exactly; a different set is
    refused; the approval records the rules."""

    from sempy_labs.migration._purview_to_fabric._engine import MigrationBlockedError

    ctl, _, _ = hp.controller()
    session = ctl.session
    plan = session.adopt_profile("microsoft-default")
    digest = session.settled_by_policy(plan)
    assert digest["count"] >= 1
    with pytest.raises(MigrationBlockedError, match="changed since"):
        session.approve_settled(plan, expected_digest="other")
    result = session.approve_settled(plan, expected_digest=digest["digest"])
    assert sorted(result["operations"]) == digest["op_ids"]
    assert result["policy"]["by_rule"]


def test_policy_edit_voids_only_changed_approvals():
    """AC-92.12: switching a rule off changes the effective value of its operations only,
    so only their approvals stop applying."""

    ctl, _, _ = hp.controller()
    session = ctl.session
    plan = session.adopt_profile("microsoft-default")
    ready = [o for o in plan["operations"] if o["status"] == "ready"]
    session.approve(op_ids=[o["op_id"] for o in ready], plan=plan)
    value = session.policy_value()
    value["edits"] = {"reuse-same-named-domain": {"enabled": False}}
    plan = session.save_policy(value)
    approved = plan["approved"]
    current = {o["op_id"]: o["fingerprint"] for o in plan["operations"]}

    def valid(op_id):
        return approved.get(op_id) is not None and approved.get(op_id) == current.get(
            op_id
        )

    reuse = next(o for o in ready if o["kind"] == "reuse_domain")
    assert not valid(reuse["op_id"])
    others = [o["op_id"] for o in ready if o["kind"] != "reuse_domain"]
    assert others and all(valid(op_id) for op_id in others)


def test_simulation_writes_nothing():
    """AC-92.8: a draft is evaluated with no write and no change to the plan."""

    ctl, _, _ = hp.controller()
    session = ctl.session
    session.plan()
    records = len(session.state.records("decisions"))
    result = session.simulate_policy(policy.adopt("microsoft-default"))
    assert len(session.state.records("decisions")) == records
    assert result["counts"]["settled"] >= 1
    assert result["diff"]["decisions"] >= 1
    assert session.policy() is None


def test_hidden_work_is_intentionally_excluded_in_the_closeout():
    """AC-92.10: a review-hidden operation is counted as intentionally excluded."""

    from sempy_labs.migration._purview_to_fabric import _closeout as closeout

    op = {"op_id": "x", "status": "ready", "included": True}
    op["review_hidden"] = {"status": "excluded", "rule": "hide-system-objects"}
    outcome, note = closeout._op_outcome(op, None, {}, [])
    assert outcome == closeout.EXCLUDED and "hide-system-objects" in note


def test_capability_deferral_resurfaces_only_when_available(monkeypatch):
    """AC-93.4: a deferral that waits for a capability resurfaces when the shipped list
    marks it available, and stays deferred."""

    from sempy_labs.migration._purview_to_fabric import _queues as queues

    review = {"status": "deferred", "until": "capability:fabric_glossary"}
    assert not queues.capability_ready(review)
    monkeypatch.setitem(policy.CAPABILITIES, "fabric_glossary", True)
    assert queues.capability_ready(review)


# -- NFR-10 ---------------------------------------------------------------------------------
def _synthetic(n):
    kinds = [
        ("create_shortcut", None),
        ("set_item_description", None),
        ("create_mirror", None),
        ("create_domain", "reuse"),
        ("apply_item_tags", None),
    ]
    assets, ops = {}, []
    for i in range(n):
        key = f"data_map:asset:{i}"
        assets[key] = {
            "object_key": key,
            "object_type": "asset",
            "name": f"orders_{i}" if i % 7 else f"tmp_orders_{i}",
            "qualified_name": f"https://acct{i % 40}.dfs.core.windows.net/c{i % 9}/f{i}",
            "source_type": "azure_datalake_gen2_path",
            "payload": {
                "status": "ACTIVE",
                "updateTime": 1_600_000_000_000,
                "attributes": {},
            },
        }
        kind, aspect = kinds[i % len(kinds)]
        ops.append(
            _op(
                f"op|{i}",
                kind=kind,
                source_keys=[key],
                choice_aspect=aspect,
                destination_group=f"collection|@c{i % 30}|*",
                before=(
                    {"description": None} if kind == "set_item_description" else None
                ),
            )
        )
    planner = SimpleNamespace(
        assets=assets,
        by_key=assets,
        collection_name=lambda c: c,
        _asset_domains=lambda k: [],
    )
    return planner, ops


def _speed() -> float:
    """How much slower this machine runs plain Python than the reference (1.0 = a
    current workstation core, where the CPU loop below takes 0.5 s)."""

    started = time.perf_counter()
    sum(i * i for i in range(10**7))
    return max(1.0, (time.perf_counter() - started) / 0.5)


def _evaluate_synthetic(n):
    planner, ops = _synthetic(n)
    compiled = policy.Policy(policy.adopt("microsoft-default"))
    best, ev = None, None
    for _ in range(2):
        ctx = policy.FactContext(
            planner, labels=[], curation=lambda op: {"curated": True}
        )
        started = time.perf_counter()
        ev = policy.evaluate(compiled, ops, ctx, _Person())
        elapsed = time.perf_counter() - started
        best = elapsed if best is None else min(best, elapsed)
    return planner, ops, compiled, ev, best


def test_evaluation_budget_10k():
    """NFR-10, scaled: 10k operations evaluate within a tenth of the 100k budget."""

    _, _, _, ev, elapsed = _evaluate_synthetic(10_000)
    assert len(ev.outcomes) > 10_000 // 3
    assert elapsed < 0.3 * _speed() * 1.5


@pytest.mark.scale
@pytest.mark.skipif(
    os.environ.get("PV2FAB_SCALE", os.environ.get("P2F_SCALE")) != "1",
    reason="opt-in: set PV2FAB_SCALE=1",
)
def test_evaluation_budget_100k():
    """NFR-10, AC-92.13: 100,000 operations in at most 3 s on a reference core (scaled
    by this machine's measured speed) and at most 200 MB more memory."""

    planner, ops, compiled, ev, elapsed = _evaluate_synthetic(100_000)
    speed = _speed()
    print(f"100k evaluation: {elapsed:.2f}s on this machine (speed factor {speed:.2f})")
    assert elapsed <= 3.0 * speed
    ctx = policy.FactContext(planner, labels=[], curation=lambda op: {"curated": True})
    tracemalloc.start()
    policy.evaluate(compiled, ops, ctx, _Person())
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    print(f"100k peak memory: {peak / 1e6:.0f} MB")
    assert peak <= 200 * 1024 * 1024


# -- Decide as policy (FR-94) and agents (AC-56.11) -------------------------------------------
def test_rows_say_who_decided_and_hidden_by_policy_filters():
    """AC-94.5: a facet Decided by and a filter Hidden by policy in All items."""

    ctl, widget, _ = hp.controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    by = {r["decided_by"] for r in ctl.rows}
    assert "rule" in by
    value = ctl.session.policy_value()
    value["user_rules"] = [
        {
            "id": "hide-tags",
            "title": "Hide new tags",
            "outcome": "hide",
            "when": {"kind": "create_tag"},
        }
    ]
    ctl.handle({"action": "policy_save", "draft": value})
    ctl.handle({"action": "view", "view": "groups", "policy_hidden": True})
    shown = widget.view_groups
    assert shown["params"]["policy_hidden"] and shown["params"]["show_hidden"]
    hidden = [r for r in ctl.rows if (r.get("review") or {}).get("rule")]
    assert hidden and shown["rows_total"] == len(hidden)


def test_policy_view_is_bounded_and_first_visit_only_without_a_policy():
    """AC-94.1, AC-94.7: the first visit opens on Policy only with no policy adopted;
    what the browser receives is aggregate."""

    ctl, widget, _ = hp.controller(policy_first=True)
    assert widget.policy["first"] is True and widget.policy["adopted"] is False
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    assert widget.policy["first"] is False and widget.policy["adopted"] is True
    assert len(widget.policy["rules"]) <= policy.MAX_RULES
    ctl.handle({"action": "policy_clear"})
    assert widget.policy["adopted"] is False and widget.policy["first"] is False


def test_by_rule_pages_operations_with_why():
    """AC-94.4."""

    ctl, widget, _ = hp.controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    ctl.handle({"action": "policy_byrule", "rule": "reuse-same-named-domain"})
    page = widget.policy["byrule"]
    assert page["total"] >= 1 and page["rows"][0]["policy"]["rule"]


def test_a_rule_from_a_worklist_card_and_from_a_manual_rule():
    """AC-94.3, AC-94.6: drafts from a card no rule covers and from a manual rule."""

    from sempy_labs.migration._purview_to_fabric._policy_ui import (
        automatic_rule,
        draft_rule,
    )

    members = [
        {
            "kind": "create_shortcut",
            "account": "acct",
            "inputs": [{"aspect": "connection", "value": ""}],
        }
    ]
    rule = draft_rule("group.x", members, "acct")
    assert (
        rule["then"] == {"accept": "connection"} and rule["when"]["account"] == "acct"
    )
    policy.validate_rule(rule)
    concept = draft_rule("defer.glossary_terms", [])
    assert (
        concept["outcome"] == "defer" and concept["when"]["concept"] == "glossary_term"
    )
    manual = {
        "name": "Defer sandbox",
        "criteria": {"query": "sandbox", "kind": "create_shortcut"},
        "action": {"intent": "review", "value": {"status": "deferred"}},
    }
    auto = automatic_rule(manual)
    assert auto["outcome"] == "defer" and auto["when"]["name"] == {
        "contains": "sandbox"
    }
    policy.validate_rule(auto)
    assert (
        automatic_rule(dict(manual, action={"intent": "include", "value": False}))
        is None
    )


def test_an_agent_can_only_propose_a_policy_rule():
    """AC-92.14, AC-56.11: a direct policy rule is refused; a proposal accepted by a
    person becomes a draft, saved only by the person."""

    from tests.purview_to_fabric.test_agent import _connect, _shared
    from sempy_labs.migration._purview_to_fabric._proposals import ProposalError

    agent, controller, widget, *_ = _shared()
    agent.plan()
    rule = {
        "id": "agent-hide-tmp",
        "title": "Hide tmp items",
        "outcome": "hide",
        "when": {"name": {"tokens": ["tmp"]}},
    }
    with pytest.raises(ProposalError) as refused:
        agent.change([{"intent": "policy_rule", "value": rule}])
    assert "added by a person" in refused.value.reasons[0]["reason"]
    with pytest.raises(ProposalError) as invalid:
        agent.propose(
            [
                {
                    "intent": "policy_rule",
                    "value": dict(rule, when={"name": {"regex": "x"}}),
                }
            ],
            rationale="Noise.",
        )
    assert "regular expressions" in invalid.value.reasons[0]["reason"]
    agent.propose([{"intent": "policy_rule", "value": rule}], rationale="Noise.")
    _connect(controller)
    row = next(
        r for r in widget.view_suggestions["rows"] if r["intent"] == "policy_rule"
    )
    controller.handle(
        {
            "action": "suggestion_accept",
            "items": [f"{row['proposal_id']}|{row['change_id']}"],
        }
    )
    assert widget.policy["new_rule"]["id"] == "agent-hide-tmp"
    assert controller.session.policy_value() is None
    assert agent.query("policy")["rows"] == []
    assert agent.query("policy_left")["rows"] == []


def test_agents_read_why_decisions_are_left():
    """FR-94: ``query("policy_left")`` gives each reason work is left, with the rule
    that would clear it, so an agent can propose the rules that clear the most."""

    from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession

    ctl, _, _ = hp.controller()
    ctl.session.adopt_profile("microsoft-default")
    agent = PurviewToFabricSession(ctl.session, agent="Test Agent", model="model-1")
    rows = {r["code"]: r for r in agent.query("policy_left")["rows"]}
    assert rows["connection"]["decisions"] >= 1 and rows["connection"]["operations"]
    assert rows["connection"]["suggested"]["outcome"] == "defer"
    assert rows["ask:ask-medium-low"]["suggested"] == {
        "ask-medium-low": {"outcome": "decide"}
    }


# -- Mappings (FR-93) -------------------------------------------------------------------------
def _tag_names(plan):
    return {
        t
        for o in plan["operations"]
        if o["kind"] == "apply_item_tags"
        for t in (o.get("after") or {}).get("tags", [])
    }


def _mapped_value(**concepts):
    value = policy.adopt("microsoft-default")
    value["mappings"] = {
        "concepts": concepts,
        "tag_names": {
            "classification": {
                "MICROSOFT.PERSONAL.*": "PII",
                "*": "{classification_short}",
            }
        },
    }
    return value


def _tags_now_value():
    """Microsoft default plus the person's own tag mappings (FR-93) and rules: terms,
    CDEs and classifications as tags, ADLS Gen2 sources in one import workspace per
    domain, SQL databases kept in Purview."""

    value = policy.adopt("microsoft-default")
    value["edits"] = {
        "defer-glossary-terms": {"enabled": False},
        "defer-coming-later": {"enabled": False},
    }
    value["mappings"] = {
        "concepts": {
            "glossary_term": {"to": "tag"},
            "cde": {"to": "tag"},
            "classification": {"to": "tag"},
        },
        "tag_names": {
            "glossary_term": "{term}",
            "cde": "CDE: {term}",
            "classification": {
                "MICROSOFT.PERSONAL.*": "PII",
                "*": "{classification_short}",
            },
        },
        "landing": {
            "azure_sql_database": "defer",
            "azure_sql_managed_instance": "defer",
        },
    }
    value["user_rules"] = [
        {
            "id": "adls-per-domain",
            "title": "Land ADLS Gen2 sources per domain",
            "outcome": "decide",
            "stage": "structure",
            "priority": 15,
            "when": {
                "type": "destination",
                "source_family": "azure_data_lake_storage_gen2",
            },
            "then": {
                "destination": {
                    "workspace": "Purview imports \u2013 {domain}",
                    "lakehouse": "adls_gen2_imports",
                }
            },
        }
    ]
    return value


def test_default_profile_projects_no_deferred_concept():
    """AC-84.6 (as amended), AC-93.1: the defaults reproduce today's behaviour."""

    ctl, _, _ = hp.controller()
    before = _tag_names(ctl.session.plan())
    after = _tag_names(ctl.session.adopt_profile("microsoft-default"))
    assert before == after == {"certified"}


def test_terms_and_classifications_mapped_to_tags():
    """AC-93.1, AC-93.2: mapped concepts become ordinary tag operations on items."""

    ctl, _, _ = hp.controller()
    session = ctl.session
    plan = session.save_policy(
        _mapped_value(glossary_term="tag", classification={"to": "tag"})
    )
    names = _tag_names(plan)
    assert {"PII", "Customer", "certified"} <= names
    creates = {
        o["after"]["name"] for o in plan["operations"] if o["kind"] == "create_tag"
    }
    assert "PII" in creates
    reasons = {d["capability"]: d["reason"] for d in plan["deferred"]}
    assert reasons["Term assignments"].startswith("Mapped to Fabric tags")
    assert session.last_plan_reason == "the policy's mapping table changed"
    budget = session.policy_summary(plan)["tag_budget"]
    assert budget["creates"] >= 2 and budget["name_limit"] == 40


def test_mapped_tags_ranked_and_the_rest_deferred():
    """AC-93.3, R69: classifications first, then CDEs, data products, terms by usage."""

    from sempy_labs.migration._purview_to_fabric._planning import Planner

    planner = Planner.__new__(Planner)
    planner.deferred = {}
    mapped = {f"t{i}": ("glossary_term", f"T{i}") for i in range(10)}
    mapped["pii"] = ("classification", "PII")
    mapped["cde"] = ("cde", "CDE: Revenue")
    entry = {
        "item": {"tags": [{"displayName": "existing"}]},
        "tags": {"native"},
        "mapped": mapped,
    }
    usage = {f"t{i}": i for i in range(10)}
    planner._rank_mapped_tags(entry, usage)
    kept = entry["tags"] - {"native"}
    assert len(kept) == 8 and {"PII", "CDE: Revenue", "T9", "T8"} <= kept
    assert "T0" in entry["deferred_tags"] and len(entry["deferred_tags"]) == 4
    assert planner.deferred["Mapped tags over the 10-per-item limit"]["count"] == 4


def test_tag_names_over_40_characters_are_blocked_not_truncated():
    """AC-93.3, AC-49.4."""

    ctl, _, _ = hp.controller()
    value = _mapped_value(glossary_term="tag")
    value["mappings"]["tag_names"][
        "glossary_term"
    ] = "A very long prefix that breaks the limit: {term}"
    plan = ctl.session.save_policy(value)
    long = [
        o
        for o in plan["operations"]
        if o["kind"] == "create_tag" and len(o["after"]["name"]) > 40
    ]
    assert long and all(o["status"] == "blocked" for o in long)
    assert all("never truncated" in o["blockers"][-1] for o in long)


def test_landing_mapping_defers_or_guides_a_source_family():
    """AC-93.1: a family mapped to defer stays out of the plan; guided is by hand."""

    ctl, _, _ = hp.controller()
    session = ctl.session
    value = policy.adopt("microsoft-default")
    value["mappings"] = {"landing": {"azure_data_lake_storage_gen2": "defer"}}
    plan = session.save_policy(value)
    adls = [
        o
        for o in plan["operations"]
        if o.get("landing_source") == "Azure Data Lake Storage Gen2"
    ]
    assert adls and all(o["status"] == "deferred" for o in adls)
    value["mappings"] = {"landing": {"azure_data_lake_storage_gen2": "guided"}}
    plan = session.save_policy(value)
    adls = [
        o
        for o in plan["operations"]
        if o.get("landing_source") == "Azure Data Lake Storage Gen2"
    ]
    assert adls and all(o["status"] == "guided" for o in adls)


@pytest.mark.parametrize(
    "mappings, reason",
    [
        ({"concepts": {"lineage": "tag"}}, "Unknown concept 'lineage'"),
        ({"concepts": {"glossary_term": "label"}}, "maps to one of defer, tag, ignore"),
        (
            {"landing": {"teradata": "mirror"}},
            "landing.teradata is one of default, defer, guided",
        ),
        ({"tag_names": {"glossary_term": "{owner}"}}, "Unknown placeholder {owner}"),
    ],
)
def test_mappings_name_only_supported_representations(mappings, reason):
    """AC-93.2: a mapping to anything the engine does not support is refused."""

    with pytest.raises(policy.PolicyError) as refused:
        policy.validate_policy(
            dict(policy.adopt("microsoft-default"), mappings=mappings)
        )
    assert any(reason in r for r in refused.value.reasons)


# -- Profiles (AC-92.16 to AC-92.20) ----------------------------------------------------------
def test_conservative_settles_nothing_and_caps_confidence():
    """AC-92.19."""

    profile = policy.get_profile("conservative")
    enabled = [r for r in profile["rules"] if r["enabled"]]
    assert not [r for r in enabled if r["outcome"] == "settle"]
    assert all(r["confidence"] in ("medium", "low") for r in enabled)
    by_id = {r["id"]: r for r in profile["rules"]}
    assert by_id["defer-stale"]["outcome"] == "ask"
    assert by_id["domain-admins-group"]["outcome"] == "ask"
    assert by_id["label-mirrored-database"]["outcome"] == "ask"
    assert by_id["pilot-wave"]["enabled"] is True
    assert profile["mappings"]["concepts"]["glossary_term"]["to"] == "defer"


def test_own_tag_mappings_and_rules_land_adls_per_domain():
    """AC-93.1: the person's own mappings make terms, CDEs and classifications tags and
    keep SQL databases deferred; their rule lands ADLS Gen2 sources in one import
    workspace per domain."""

    ctl, _, _ = hp.controller()
    plan = ctl.session.save_policy(_tags_now_value())
    assert {"PII", "Customer"} <= _tag_names(plan)
    created = [
        o["destination"].get("name")
        for o in plan["operations"]
        if o["kind"] == "create_workspace"
    ]
    assert created and all(n.startswith("Purview imports \u2013 ") for n in created)
    imports = {
        o["op_id"]
        for o in plan["operations"]
        if o["kind"] == "create_workspace"
        and str(o["destination"].get("name")).startswith("Purview imports")
    }

    def in_imports(op):
        ws = op["destination"].get("workspace_id")
        return isinstance(ws, dict) and ws.get("op") in imports

    adls = {
        o["destination"].get("name")
        for o in plan["operations"]
        if o["kind"] == "create_lakehouse" and in_imports(o)
    }
    assert adls == {"adls_gen2_imports"}
    sql = [
        o for o in plan["operations"] if o.get("landing_source") == "Azure SQL Database"
    ]
    assert sql and all(o["status"] == "deferred" for o in sql)


def test_an_override_must_name_an_inherited_rule():
    base = policy.get_profile("microsoft-default")
    with pytest.raises(policy.PolicyError) as refused:
        policy.validate(
            _profile(
                [],
                extends="microsoft-default@1.1.0",
                overrides={"no-such-rule": {"enabled": False}},
            ),
            base,
        )
    assert "names no inherited rule 'no-such-rule'" in refused.value.reasons[0]


def test_an_update_of_the_profile_changes_nothing_until_adopted(monkeypatch):
    """AC-92.16: the adopted profile is pinned; a new shipped version shows a diff and
    changes recorded outcomes only when the person adopts it."""

    ctl, _, _ = hp.controller()
    session = ctl.session
    plan = session.adopt_profile("microsoft-default")
    settled = sorted(
        o["op_id"] for o in plan["operations"] if (o.get("policy") or {}).get("settled")
    )
    assert settled
    shipped = dict(policy.shipped())
    newer = dict(shipped["microsoft-default"])
    newer["version"] = "1.2.0"
    newer["rules"] = [r for r in newer["rules"] if r["id"] != "reuse-same-named-domain"]
    newer = policy.validate(policy.snapshot(newer))
    monkeypatch.setitem(shipped, "microsoft-default", newer)
    monkeypatch.setattr(policy, "_SHIPPED", shipped)
    summary = session.policy_summary()
    assert summary["update"] == {"version": "1.2.0", "hash": newer["hash"]}
    plan = session.plan()
    assert (
        sorted(
            o["op_id"]
            for o in plan["operations"]
            if (o.get("policy") or {}).get("settled")
        )
        == settled
    )
    diff = session.profile_update_diff()
    assert diff["version"] == "1.2.0" and diff["diff"]["decisions"] >= 1


def _ship(monkeypatch, **changes):
    shipped = dict(policy.shipped())
    profile = dict(shipped["microsoft-default"], **changes)
    profile = policy.validate(policy.snapshot(profile))
    monkeypatch.setitem(shipped, "microsoft-default", profile)
    monkeypatch.setattr(policy, "_SHIPPED", shipped)
    return profile


def test_an_update_is_offered_only_for_a_newer_version_or_changed_rules(monkeypatch):
    """The same version reworded is no update; the same version with different rules
    is one (flagged same_version); an older shipped version never is."""

    ref = policy.adopt("microsoft-default")["profile"]
    base = policy.get_profile("microsoft-default")
    reworded = [dict(r, title=r["title"] + " (reworded)") for r in base["rules"]]
    _ship(monkeypatch, rules=reworded)
    assert policy.update_of(ref) is None
    fewer = [r for r in base["rules"] if r["id"] != "reuse-same-named-domain"]
    changed = _ship(monkeypatch, rules=fewer)
    assert policy.update_of(ref) == {
        "version": base["version"],
        "hash": changed["hash"],
        "same_version": True,
    }
    _ship(monkeypatch, rules=fewer, version="1.0.0")
    assert policy.update_of(ref) is None


def test_a_migration_pinned_to_a_profile_no_longer_shipped_still_opens():
    """A migration that adopted Fabric-first (no longer shipped) keeps its pinned
    snapshot: its rules still apply, no update is offered, and a note says why."""

    snapshot = policy.snapshot(
        dict(
            policy.get_profile("microsoft-default"),
            id="fabric-first",
            name="Fabric-first (tags now)",
        )
    )
    pinned = policy.validate(snapshot)
    assert "fabric-first" not in policy.shipped()
    value = {
        "profile": {
            "id": "fabric-first",
            "version": pinned["version"],
            "hash": pinned["hash"],
            "name": pinned["name"],
            "snapshot": snapshot,
        },
        "edits": {},
        "user_rules": [],
        "mappings": {},
    }
    ctl, widget, _ = hp.controller()
    session = ctl.session
    plan = session.save_policy(value)
    assert any((o.get("policy") or {}).get("settled") for o in plan["operations"])
    summary = session.policy_summary(plan)
    assert summary["adopted"] and not summary["problem"]
    assert summary["profile"]["id"] == "fabric-first"
    assert summary["update"] is None
    assert summary["retired"] == (
        "This migration uses the Fabric-first (tags now) profile, which is no longer "
        "shipped; its rules are kept as your own."
    )
    assert session.profile_update_diff() is None
    ctl.handle({"action": "policy_view"})
    assert widget.policy["retired"] == summary["retired"]
    assert (
        session.policy_summary(session.adopt_profile("microsoft-default"))["retired"]
        is None
    )


# -- decisions, not operations (FR-94) -------------------------------------------------
def _left(op_id, kind="create_shortcut", status="needs_decision", account="acct", **f):
    return _op(
        op_id,
        kind,
        status=status,
        destination_account=f"shortcut|Azure Data Lake Storage Gen2|{account}",
        **f,
    )


def test_left_work_counts_decisions_not_operations():
    """Operations that ask the same question about one account are one decision; work
    that waits, guided tasks and blocked work are not decisions; each reason says how
    many decisions and operations it covers, with a rule that would clear it."""

    connection = [{"aspect": "connection", "value": None}]
    ops = [
        _left(
            f"s{i}", inputs=list(connection), blockers=["Choose the Fabric connection"]
        )
        for i in range(3)
    ]
    ops.append(
        _left(
            "other",
            account="acct2",
            inputs=list(connection),
            blockers=["Choose the Fabric connection"],
        )
    )
    ops.append(
        _left(
            "start",
            kind="start_mirror",
            status="blocked",
            blockers=["Waiting for its prerequisite 'Mirror' (needs_decision)."],
        )
    )
    ops.append(
        _left(
            "denied",
            status="blocked",
            blockers=["Needs Contributor on 'Sales' to write there."],
        )
    )
    ops.append(
        _left(
            "guided",
            kind="guided_landing",
            status="guided",
            policy={"outcome": "settle", "rule": "guided-as-tasks", "task": ["guided"]},
        )
    )
    asked = {"outcome": "ask", "rule": "ask-duplicates", "title": "Dupes"}
    ops.append(
        _left("asked", account="acct3", inputs=list(connection), policy=dict(asked))
    )
    # A ready operation a rule asks about is reviewed before approving: no question.
    ops.append(_left("review", "set_item_description", "ready", policy=dict(asked)))
    counts = policy.partition(ops, lambda op: None)
    # Every account without a connection is one decision (the connections card).
    assert counts["left"] == 5 and counts["decisions"] == 2
    assert counts["waiting"] == 1 and counts["blocked"] == 1 and counts["guided"] == 1
    assert counts["review"] == 1
    assert sum(counts[b] for b in policy.BUCKETS) == len(ops)
    reasons = {r["code"]: r for r in counts["reasons"]}
    assert reasons["connection"]["decisions"] == 1 and reasons["connection"]["ops"] == 4
    assert reasons["ask:ask-duplicates"]["decisions"] == 1
    assert (
        reasons["ask:ask-duplicates"]["text"] == "asked by the rule \u201cDupes\u201d"
    )
    assert counts["guided_groups"] == [
        {
            "source": "Azure Data Lake Storage Gen2",
            "account": "acct",
            "task": "guided",
            "count": 1,
        }
    ]
    shipped = policy.Policy(
        policy.adopt("microsoft-default"),
        profile=policy.get_profile("microsoft-default"),
    )
    found = policy.suggestions(reasons["connection"], shipped)
    assert [s["rule"]["outcome"] for s in found] == ["defer", "settle"]
    assert found[0]["rule"]["when"]["connection_found"] is False
    assert found[1]["rule"]["then"] == {"task": "connection"}
    for suggestion in found:
        policy.validate_rule(suggestion["rule"])
    edit = policy.suggest(reasons["ask:ask-duplicates"], shipped)["edit"]
    assert edit == {"ask-duplicates": {"outcome": "decide"}}


def test_shipped_profiles_ask_less_and_make_guided_work_tasks():
    """Iteration 2: no profile asks for large groups; a new workspace the template names
    is decided (asked in Conservative); guided work is a task (asked in Conservative).
    """

    for pid in ("microsoft-default", "fast-lift-and-shift"):
        rules = {r["id"]: r for r in policy.get_profile(pid)["rules"]}
        assert "ask-big-cards" not in rules and "ask-new-workspace" not in rules
        assert rules["new-workspace-by-template"]["outcome"] == "decide"
        assert rules["guided-as-tasks"]["outcome"] == "settle"
    rules = {r["id"]: r for r in policy.get_profile("conservative")["rules"]}
    assert rules["new-workspace-by-template"]["outcome"] == "ask"
    assert rules["guided-as-tasks"]["outcome"] == "ask"


def test_guided_work_is_a_task_and_why_names_the_matched_facts():
    """A guided landing is a task (Run > Guided work), not a decision; an ask keeps it a
    decision. Each outcome names the facts that matched (AC-92.9)."""

    rule = _rule(
        id="tasks",
        outcome="settle",
        when={"guided_steps": True},
        then={"task": True},
    )
    op = _op("g", "guided_landing", status="guided")
    entry = _evaluate([rule], [op]).outcomes["g"]
    assert entry["task"] == ["guided"] and entry["matched"] == [["guided_steps", True]]
    entry = _evaluate([dict(rule, outcome="ask")], [op]).outcomes["g"]
    assert "task" not in entry


def test_suggested_rule_defers_landings_with_no_connection():
    """ "Make a rule from this" on "no connection matched": the drafted rule defers the
    landings no connection serves and leaves the others (simulated, nothing written)."""

    ctl, _, _ = hp.controller()
    session = ctl.session
    session.adopt_profile("microsoft-default")
    before = session.policy_summary()["counts"]
    reason = next(r for r in before["reasons"] if r["code"] == "connection")
    value = session.policy_value()
    value["user_rules"] = [reason["suggest"]["rule"]]
    records = len(session.state.records("decisions"))
    sim = session.simulate_policy(value)
    assert len(session.state.records("decisions")) == records
    after = sim["counts"]
    # Deferred landings no longer need a destination either.
    assert after["decisions"] <= before["decisions"] - reason["decisions"]
    assert after["deferred"] == before["deferred"] + reason["ops"]
    assert not any(r["code"] == "connection" for r in after["reasons"])


def test_medium_destinations_in_the_domain_workspace_are_decided():
    """Iteration 2: a source group whose domain is known (Medium) lands in the domain
    workspace the template names, decided (you approve); Conservative asks."""

    ctl, _, _ = hp.controller()
    ctl.session.adopt_profile("microsoft-default")
    ev = ctl.session.policy_evaluation()
    decided = [
        e
        for e in ev.destinations.values()
        if e["rule"] == "domain-workspace-by-template"
    ]
    assert decided and all(e["outcome"] == "decide" for e in decided)
    ctl.session.adopt_profile("conservative")
    ev = ctl.session.policy_evaluation()
    asked = [
        e
        for e in ev.destinations.values()
        if e["rule"] == "domain-workspace-by-template"
    ]
    assert asked and all(e["outcome"] == "ask" for e in asked)


# -- Fabric round 12 ------------------------------------------------------------------------
def _adopted(pid="microsoft-default"):
    ctl, widget, fabric = hp.controller()
    ctl.handle({"action": "policy_adopt", "profile": pid})
    ctl.handle({"action": "decide_view", "tab": "worklist"})
    return ctl, widget, fabric


def _tags_now():
    """A controller whose policy is Microsoft default with the tags-now mappings."""

    ctl, widget, fabric = hp.controller()
    ctl.handle({"action": "policy_save", "draft": _tags_now_value()})
    ctl.handle({"action": "decide_view", "tab": "worklist"})
    return ctl, widget, fabric


def test_every_account_without_a_connection_is_one_decision():
    """The connections card holds every account whose decision is the connection; the
    strip, the Worklist and the agent view count it once, and one action records a
    connection per account."""

    ctl, widget, _ = _adopted()
    rows = widget.decide["worklist"]["rows"]
    conns = [r for r in rows if r["type"] == "conns"]
    assert len(conns) == 1 and conns[0]["accounts_total"] >= 2
    assert not any(
        r["type"] == "group" and str(r.get("reason")).startswith("Choose the Fabric")
        for r in rows
    )
    assert widget.policy["counts"]["decisions"] == widget.decide["worklist"]["left"]
    account = conns[0]["accounts"][0]
    connection = next(iter(ctl.session.fabric.list_connections()))["id"]
    item = {k: account[k] for k in ("group", "sub", "digest")}
    item.update(count=account["ops"], value=connection)
    ctl.handle({"action": "wl_conns", "items": [item]})
    assert "Recorded the connection of 1 account" in widget.status["message"]
    ctl.handle({"action": "decide_view", "tab": "worklist"})
    left = [r for r in widget.decide["worklist"]["rows"] if r["type"] == "conns"]
    assert not left or left[0]["accounts_total"] == conns[0]["accounts_total"] - 1


def test_connection_tasks_take_missing_connections_out_of_the_decisions():
    """ "Make guided tasks to create them": a rule turns each missing connection into a
    guided task in Run, so it is no longer a decision."""

    ctl, widget, _ = _adopted()
    session = ctl.session
    before = session.policy_summary()["counts"]
    reason = next(r for r in before["reasons"] if r["code"] == "connection")
    tasks = reason["suggestions"][1]["rule"]
    value = session.policy_value()
    value["user_rules"] = [tasks]
    session.save_policy(value)
    after = session.policy_summary()["counts"]
    assert not any(r["code"] == "connection" for r in after["reasons"])
    assert after["connection_tasks"] >= 1
    assert after["decisions"] < before["decisions"]
    assert any(g["task"] == "connection" for g in after["guided_groups"])


def test_unhide_is_an_exception_listed_and_reset_to_policy():
    """AC-92.9: showing an item a rule hid is the person's exception: counted, listed
    and handed back with Reset to policy."""

    ctl, widget, _ = _adopted()
    session = ctl.session
    value = session.policy_value()
    value["user_rules"] = [
        {
            "id": "my-hide-orders",
            "title": "Hide the orders folder",
            "outcome": "hide",
            "when": {"type": "shortcut", "name": {"glob": "orders*"}},
        }
    ]
    plan = session.save_policy(value)
    hidden = next(
        o for o in plan["operations"] if (o.get("review_hidden") or {}).get("rule")
    )
    ctl.handle(
        {
            "action": "policy_exception",
            "op_id": hidden["op_id"],
            "aspect": "review",
            "value": None,
        }
    )
    ex = widget.policy["exceptions"]
    assert ex["count"] == 1 and ex["rows"][0]["rule"] == "my-hide-orders"
    op = next(
        o for o in session.held_plan()["operations"] if o["op_id"] == hidden["op_id"]
    )
    assert not op.get("review_hidden")
    ctl.handle(
        {"action": "policy_reset_op", "op_id": hidden["op_id"], "aspect": "review"}
    )
    assert widget.policy["exceptions"]["count"] == 0
    op = next(
        o for o in session.held_plan()["operations"] if o["op_id"] == hidden["op_id"]
    )
    assert (op.get("review_hidden") or {}).get("rule") == "my-hide-orders"


def test_by_rule_lists_what_a_rule_won_and_how_much_more_it_matched():
    ctl, widget, _ = _adopted()
    rules = {r["id"]: r for r in widget.policy["rules"]}
    for rid, r in rules.items():
        if not r["applies"]:
            continue
        page = ctl._byrule_page(rid, 0, "")
        assert page["total"] == r["wins"], rid
        assert page["also"] == r["also"], rid
        assert all(
            (row["policy"] or {}).get("rule") == rid
            or (row["review"] or {}).get("rule") == rid
            for row in page["rows"]
        )


def test_deferred_and_hidden_counts_say_why():
    """The deferred count opens a breakdown: the SQL databases a landing mapping keeps
    in Purview, and the rules that defer."""

    ctl, widget, _ = _tags_now()
    counts = widget.policy["counts"]
    reasons = counts["deferred_reasons"]
    assert sum(r["ops"] for r in reasons) == counts["deferred"]
    assert any("landing mapping" in r["text"] for r in reasons)


def test_policy_notes_are_not_stored_in_plan_rows():
    """Adopting a profile changes each operation's derived policy note only: no plan
    row is rewritten for it (the Fabric store appends every changed row)."""

    from sempy_labs.migration._purview_to_fabric import _plan_storage as storage

    ctl, _, _ = hp.controller()
    session = ctl.session
    session.plan()
    rows = len(session.state.records("plan_operations"))
    plan = session.adopt_profile("microsoft-default")
    assert any(o.get("policy") for o in plan["operations"])
    written = session.state.records("plan_operations")
    assert all("policy" not in r["operation"] for r in written)
    assert len(written) - rows < len(plan["operations"])
    assert storage.op_hash(plan["operations"][0]) == storage.op_hash(
        storage.stored_form(plan["operations"][0])
    )


def test_after_a_restart_the_saved_plan_shows_with_its_policy():
    """Fabric round 13: after a kernel restart (no Purview, nothing planned), the saved
    revision is shown with the policy evaluated again in memory: the same decisions
    left and Policy tabs, no planning, no new revision, no Purview read."""

    first, before, _ = hp.controller()
    first.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    first.handle({"action": "decide_view", "tab": "worklist"})
    expected = before.decide["worklist"]["left"]
    revision = before.plan["revision"]
    ctl, widget, _ = hp.restarted_with_policy()
    session = ctl.session
    plans = len(session.state.records("plans"))
    assert widget.connection.get("purview_sign_in_needed")
    ctl.handle({"action": "home_summary"})
    assert not (widget.home or {}).get("partial") and widget.home.get("queues")
    ctl.handle({"action": "plan", "saved": True})
    ctl.handle({"action": "decide_view", "tab": "worklist"})
    assert widget.plan["revision"] == revision
    assert widget.decide["worklist"]["left"] == expected
    assert widget.policy["adopted"] and widget.policy["counts"]["decisions"] == expected
    assert session._plan_cache is None  # nothing was planned
    assert len(session.state.records("plans")) == plans


def test_the_first_overview_after_a_restart_already_has_the_policy():
    """Fabric spot check of 566bbd19: the first Overview after a restart showed the
    saved rows without the policy (No policy yet, most changes needing you) until
    Questions loaded. Home is published with the policy evaluated over the held
    revision, so its questions and ready count equal what Questions and Run show."""

    first, before, _ = hp.controller()
    first.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    first.handle({"action": "decide_view", "tab": "worklist"})
    questions = before.decide["worklist"]["left"]
    ctl, widget, _ = hp.restarted_with_policy()
    seen = []
    publish_home = ctl._publish_home

    def recording(*a, **k):
        seen.append(dict(getattr(widget, "policy", None) or {}))
        return publish_home(*a, **k)

    ctl._publish_home = recording
    ctl.handle({"action": "home_summary"})
    assert seen and seen[0].get("adopted")
    assert seen[0]["counts"]["decisions"] == questions
    home_ready = widget.home["to_approve"]
    ctl.handle({"action": "plan", "saved": True})
    ctl.handle({"action": "decide_view", "tab": "worklist"})
    assert widget.decide["worklist"]["left"] == questions
    assert widget.policy["counts"]["decisions"] == questions
    assert widget.plan["stats"]["to_approve"] == home_ready


def test_a_saved_plan_whose_policy_decisions_changed_is_planned_again():
    """When Fabric changed since the plan was saved (the policy decides otherwise), the
    saved revision is not shown as current."""

    ctl, _, fabric = hp.restarted_with_policy()
    fabric.connections.clear()
    assert ctl.session.saved_plan() is None
    assert ctl.session.saved_plan_rejected == "policy_decides_differently"


def test_a_rejected_saved_plan_is_checked_once_and_planned_once():
    """Fabric round 15: after a restart whose saved plan is not current, Decide does not
    check it again (Home did), and the plan is built once from the rules' decisions
    over it and the Fabric reads the check made, without reading the saved rows again;
    it is the same plan as one built from scratch. The reason is in the timings."""

    from unittest import mock

    from sempy_labs.migration._purview_to_fabric import _timings
    from sempy_labs.migration._purview_to_fabric._planning import Planner

    ctl, widget, fabric = hp.restarted_with_policy()
    fabric.connections.clear()
    session = ctl.session
    ctl.handle({"action": "home_summary"})
    assert session.saved_plan_rejected == "policy_decides_differently"
    store = session.store
    reads, contexts = [], []
    for name in ("load_plan_operations", "load_plan_operation_index"):
        original = getattr(store, name)
        setattr(
            store,
            name,
            lambda *a, _o=original, _n=name, **k: reads.append(_n) or _o(*a, **k),
        )
    original_context = type(session)._policy_context
    with (
        mock.patch.object(
            Planner, "build", autospec=True, side_effect=Planner.build
        ) as built,
        mock.patch.object(
            type(session),
            "_policy_context",
            lambda self, *a, **k: contexts.append(1) or original_context(self, *a, **k),
        ),
        mock.patch.object(
            fabric, "list_connections", wraps=fabric.list_connections
        ) as listed,
    ):
        ctl.handle({"action": "plan", "saved": True})
    assert built.call_count == 1 and not reads and listed.call_count == 0
    assert len(contexts) <= 2
    assert "plan.saved_rejected:policy_decides_differently" in {
        p["phase"] for p in widget.timings["last"]["phases"]
    }
    assert "saved_rejected" in _timings.report(1)
    shown = [(o["op_id"], o["status"]) for o in session.held_plan()["operations"]]
    fresh = [(o["op_id"], o["status"]) for o in session.plan()["operations"]]
    assert shown == fresh


def test_automatic_replan_is_visible_and_not_repeated_for_unchanged_inputs():
    ctl, widget, fabric = hp.restarted_with_policy()
    session = ctl.session
    before = session.latest_plan()
    fabric.connections.clear()
    ctl.handle({"action": "home_summary"})
    ctl.handle({"action": "plan", "saved": True})
    notice = widget.home["plan_update"]
    assert notice["from_revision"] == before["revision"]
    assert notice["revision"] == before["revision"] + 1
    assert notice["changed"] > 0 and notice["items"]
    assert notice["reason"] == "policy_decides_differently"
    assert session.latest_plan()["automatic_update"] == notice
    revisions = len(session.state.records("plans"))
    session._held_plan = None
    ctl.handle({"action": "plan", "saved": True})
    assert len(session.state.records("plans")) == revisions
    assert widget.home["plan_update"] == notice


@pytest.mark.parametrize("actor", ["another-reviewer", "current"])
def test_automatic_replan_preserves_approved_work(actor):
    from sempy_labs.migration._purview_to_fabric import _contract as contract

    ctl, widget, fabric = hp.restarted_with_policy()
    session = ctl.session
    before = deepcopy(session.latest_plan())
    operations = session.saved_operations(plan=before)
    op = next(o for o in operations if o["status"] == "ready")
    approval = contract.make_approval(
        session.state.migration["migration_id"],
        before,
        {op["op_id"]: op["fingerprint"]},
        session._actor_name() if actor == "current" else actor,
    )
    approval = deepcopy(session.state.put("approvals", approval))
    session._try_save("Test approval")
    fabric.connections.clear()
    ctl.handle({"action": "home_summary"})
    ctl.handle({"action": "plan", "saved": True})
    assert session.latest_plan() == before
    assert session.saved_operations(plan=before) == operations
    assert session.state.get("approvals", approval["approval_id"]) == approval
    assert widget.home["plan_state"] == "review"
    assert "not updated automatically" in widget.home["problem"]


def test_replanned_home_is_published_only_with_matching_policy(monkeypatch):
    ctl, widget, fabric = hp.restarted_with_policy()
    fabric.connections.clear()
    ctl.handle({"action": "home_summary"})
    seen = []
    publish = ctl._publish_home

    def recording(*args, **kwargs):
        assert widget.home["evaluating"]
        assert widget.policy["plan_id"] == widget.plan["plan_id"]
        assert widget.policy["counts"]
        publish(*args, **kwargs)
        seen.append(widget.home)

    monkeypatch.setattr(ctl, "_publish_home", recording)
    ctl.handle({"action": "plan", "saved": True})
    assert seen and not seen[-1].get("evaluating")
    assert seen[-1]["plan_id"] == widget.policy["plan_id"]


def test_a_cold_start_keeps_the_saved_overview_and_builds_the_worklist_after(
    monkeypatch,
):
    """Audit final8: Overview read from the saved revision stays on screen while that
    same revision loads (it never goes back to counting), and on a large plan the
    Worklist is built after Overview, not before it."""

    from sempy_labs.migration._purview_to_fabric import _widget

    ctl, widget, _ = hp.restarted_with_policy()
    monkeypatch.setattr(_widget, "DEFER_WORKLIST_OPS", 0)
    widget.tab, widget.decide = "connect", {}
    ctl.handle({"action": "home_summary"})
    shown = widget.home
    assert shown["queues"] and shown["saved"] and not shown.get("evaluating")
    seen = []
    publish_tasks = ctl._publish_tasks

    def recording(*args, **kwargs):
        seen.append(dict(widget.home))
        return publish_tasks(*args, **kwargs)

    monkeypatch.setattr(ctl, "_publish_tasks", recording)
    ctl.handle({"action": "plan", "saved": True})
    assert seen and not any(h.get("evaluating") for h in seen)
    assert widget.home["plan_id"] == shown["plan_id"] == widget.policy["plan_id"]
    assert widget.home["queues"] == shown["queues"]
    assert widget.decide["stale"] and not widget.decide.get("worklist")
    # Only the plan whose Worklist was skipped is prefetched by the browser.
    assert widget.decide["deferred"] == widget.home["plan_id"]
    ctl.handle({"action": "view", "view": "groups"})
    assert not widget.decide.get("stale") and widget.decide["worklist"]
    assert not widget.decide.get("deferred")


def test_failed_plan_publication_exits_counting_with_an_error(monkeypatch):
    ctl, widget, _ = hp.restarted_with_policy()

    def failed(*args, **kwargs):
        raise RuntimeError("Plan display unavailable")

    monkeypatch.setattr(ctl, "_publish_tasks", failed)
    ctl.handle({"action": "plan", "saved": True})
    assert not widget.home.get("evaluating")
    assert widget.home["plan_state"] == "review"
    assert "Plan display unavailable" in widget.home["problem"]


# -- Fabric round 13b ------------------------------------------------------------------------
def _landing_op(op_id, *aspects, task=("connection",)):
    return {
        "op_id": op_id,
        "kind": "create_shortcut",
        "status": "needs_decision",
        "included": True,
        "destination_group": "g1",
        "inputs": [{"aspect": a, "value": ""} for a in aspects],
        "blockers": ["Choose the Fabric connection for 'acct'"],
        "policy": {
            "outcome": "settle",
            "rule": "my-connection-tasks",
            "task": list(task),
        },
    }


def test_a_connection_task_holds_the_landing_s_other_questions():
    """Making the missing connection a guided task takes the landing out of the
    decisions even when it also needs a backing storage path (asked once the connection
    exists); where its group lands stays a decision."""

    from sempy_labs.migration._purview_to_fabric._dest_ui import _not_a_decision

    path_only = _landing_op("a", "connection", "storage_path")
    with_dest = _landing_op("b", "connection", "storage_path", "workspace")
    counts = policy.partition([path_only, with_dest], lambda op: None)
    assert counts["guided"] == 1 and counts["left"] == 1
    assert [r["code"] for r in counts["reasons"]] == ["destination"]
    assert counts["connection_tasks"] == 1
    # The Worklist card asks nothing: Where it goes asks where an open group lands,
    # and a group not open waits for the connection with it.
    assert _not_a_decision([path_only], set())
    assert _not_a_decision([with_dest], {"g1"})
    assert _not_a_decision([with_dest], set())
    assert not _not_a_decision([dict(with_dest, policy={})], set())
    # Without the task, both are decisions.
    plain = dict(path_only, policy={})
    assert policy.partition([plain], lambda op: None)["left"] == 1


def test_connection_tasks_lower_decisions_left_in_draft_and_after_saving():
    """ "Draft a rule: guided tasks for all": the draft's simulation and the saved policy
    count one decision fewer (the connections card), the same in the strip and the
    Worklist, and the draft's operations move to guided tasks."""

    ctl, widget, _ = _adopted()
    before = widget.decide["worklist"]["left"]
    assert widget.policy["counts"]["decisions"] == before
    reason = next(
        r for r in widget.policy["counts"]["reasons"] if r["code"] == "connection"
    )
    tasks = next(
        s
        for s in reason["suggestions"]
        if (s["rule"].get("then") or {}).get("task") == "connection"
    )
    assert tasks["label"].startswith("Draft a rule")
    draft = ctl.session.policy_value()
    draft["user_rules"] = [dict(tasks["rule"], enabled=True)]
    ctl.handle({"action": "policy_simulate", "draft": draft, "sim_seq": 1})
    sim = widget.policy["sim"]
    assert sim["counts"]["decisions"] == before - reason["decisions"]
    assert sim["counts"]["guided"] > widget.policy["counts"]["guided"]
    assert any(k.endswith("\u2192task") for k in sim["diff"]["moves"])
    ctl.handle({"action": "policy_save", "draft": draft})
    ctl.handle({"action": "decide_view", "tab": "worklist"})
    after = widget.decide["worklist"]["left"]
    assert after == before - reason["decisions"] == sim["counts"]["decisions"]
    assert widget.policy["counts"]["decisions"] == after
    assert not [r for r in widget.decide["worklist"]["rows"] if r["type"] == "conns"]


def test_listing_one_deferred_or_hidden_reason_lists_exactly_its_operations():
    """ "List them in All items" lists the operations of the reason clicked (its rule,
    or the plan's own reason), as many as the strip says."""

    ctl, widget, _ = _adopted()
    value = ctl.session.policy_value()
    value["user_rules"] = [
        {
            "id": "hide-tags",
            "title": "Hide new tags",
            "outcome": "hide",
            "when": {"kind": "create_tag"},
        }
    ]
    ctl.handle({"action": "policy_save", "draft": value})
    counts = widget.policy["counts"]
    checked = 0
    for bucket in ("hidden", "deferred"):
        for reason in counts[f"{bucket}_reasons"]:
            ctl.handle(
                {
                    "action": "view",
                    "view": "groups",
                    "policy_hidden": False,
                    "out": bucket,
                    "out_rule": reason["rule"] or "",
                    "out_text": "" if reason["rule"] else reason["text"],
                    "out_label": reason["text"],
                }
            )
            shown = widget.view_groups
            assert shown["params"]["out"] == bucket
            assert shown["rows_total"] == reason["ops"], (bucket, reason)
            checked += 1
    assert checked >= 2
    ctl.handle({"action": "view", "view": "groups", "out": ""})
    assert not widget.view_groups["params"].get("out_rule")


def test_every_action_reports_its_phases(monkeypatch):
    """Support diagnostics: each action's per-phase timings are kept on the widget and
    add up to its total; store calls are timed as phases."""

    ctl, widget, _ = _adopted()
    from itertools import count

    from sempy_labs.migration._purview_to_fabric import _timings

    ticks = count()
    monkeypatch.setattr(
        _timings, "time", SimpleNamespace(perf_counter=lambda: next(ticks) / 100)
    )
    ctl.handle({"action": "policy_adopt", "profile": "conservative"})
    last = widget.timings["last"]
    assert last["action"] == "policy_adopt"
    names = {p["phase"] for p in last["phases"]}
    assert {"policy.eval", "store.write", "publish.worklist"} <= names
    own = [p for p in last["phases"] if not p.get("parallel")]
    assert abs(sum(p["seconds"] for p in own) - last["seconds"]) < 0.05
    assert widget.timings["text"].startswith("policy_adopt ")
    assert widget.timings["recent"][0] is last
    assert _timings.recent()[0] is last
    assert "policy.eval" in _timings.report(1)


def test_actions_pause_the_garbage_collector_and_restore_it():
    """Planning actions run with the cyclic collector paused (it scanned the whole
    loaded state); it is on again after, and long Fabric-bound actions keep it on."""

    import gc

    from sempy_labs.migration._purview_to_fabric import _timings as timings

    ctl, widget, _ = _adopted()
    seen = []
    for name in ("policy_reset", "reassess"):
        setattr(ctl, name, lambda data, name=name: seen.append((name, gc.isenabled())))
    ctl.handle({"action": "policy_reset"})
    ctl.handle({"action": "reassess"})
    assert seen == [("policy_reset", False), ("reassess", True)]
    assert gc.isenabled()
    with timings.paused_gc():
        with timings.paused_gc():
            assert not gc.isenabled()
        assert not gc.isenabled()
    assert gc.isenabled()


def test_a_policy_change_after_the_first_build_is_patched_not_rebuilt():
    """When the rules decide differently on the plan just built, the plan follows by an
    incremental patch where that is provably local, not by building every operation
    again (in Fabric one adopt built the plan six times)."""

    from unittest import mock

    from sempy_labs.migration._purview_to_fabric import _incremental
    from sempy_labs.migration._purview_to_fabric._planning import Planner

    ctl, _, _ = _tags_now()
    session = ctl.session
    expected = session.plan()
    original = type(session)._apply_policy
    calls = []

    def changed_once(self, *args, **kwargs):
        result = original(self, *args, **kwargs)
        calls.append(result)
        return True if len(calls) == 1 else result

    with (
        mock.patch.object(type(session), "_apply_policy", changed_once),
        mock.patch.object(
            Planner, "build", autospec=True, side_effect=Planner.build
        ) as built,
        mock.patch.object(
            _incremental, "patch", side_effect=_incremental.patch
        ) as patched,
    ):
        plan = session.plan()
    assert built.call_count == 1 and patched.call_count >= 1
    assert [(o["op_id"], o["status"]) for o in plan["operations"]] == [
        (o["op_id"], o["status"]) for o in expected["operations"]
    ]


def test_ages_are_as_of_the_inventory_so_outcomes_do_not_drift_with_the_clock():
    """Fabric round 15: an asset crossing "not updated in 365 days" while the plan was
    shown changed a deferral (80 -> 81) and kept a restart from using the saved plan.
    Ages are measured to the inventory, so a later evaluation decides the same."""

    import time
    from unittest import mock

    ctl, _, _ = _adopted()
    session = ctl.session
    rows = session.held_plan()["operations"]
    planner = session._policy_planner(session.state)
    snapshot = session.state.latest_snapshot()
    stamp = policy.epoch_of(snapshot.get("completed_at") or snapshot["started_at"])
    assert stamp is not None
    # Updated 100 days before the inventory: not stale then, stale 400 days later.
    landing = next(
        o
        for o in rows
        if o["kind"] == "create_shortcut"
        and o.get("source_keys")
        and o["source_keys"][0] in planner.by_key
    )
    asset = (
        planner.assets.get(landing["source_keys"][0])
        or planner.by_key[landing["source_keys"][0]]
    )
    asset.setdefault("payload", {})["updateTime"] = int((stamp - 100 * 86400) * 1000)

    def age():
        session._policy_reads = {}
        ctx = session._policy_context(session.state, planner, rows, session.policy())
        ctx._asset_memo, ctx._combined, ctx._more = {}, {}, {}
        ctx.need = None
        return policy.op_facts(landing, ctx)["age_days"]

    assert round(age()) == 100
    with mock.patch("time.time", return_value=time.time() + 400 * 86400):
        assert round(age()) == 100


# -- Fabric round 16 ------------------------------------------------------------------------
def _restart(ctl, fabric):
    """A new kernel over the same saved state and Fabric (no Purview sign-in)."""

    from tests.purview_to_fabric import fakes

    old = ctl.session
    session, _ = fakes.make_session(
        store=old.store,
        fabric=fabric,
        token=old.token_provider,
        migration_id=old.state.migration["migration_id"],
    )
    session.purview_account = old.purview_account
    session.connect()
    return session


def test_a_decision_that_changes_no_operation_still_updates_the_saved_plan():
    """A policy edit whose decisions plan the same operations keeps the revision (same
    signature), but what it was planned from changed: the saved revision says so, or
    every restart rejects it and plans again (Fabric round 16)."""

    ctl, _, fabric = _adopted()
    session = ctl.session
    before = session.latest_plan()
    value = session.policy_value()
    value["user_rules"] = [
        {
            "id": "my-noop",
            "title": "Hide nothing that exists",
            "outcome": "hide",
            "when": {"name": "no-such-name-anywhere"},
        }
    ]
    session.save_policy(value)
    assert session.latest_plan()["signature"] == before["signature"]
    restarted = _restart(ctl, fabric)
    assert restarted.saved_plan() is not None, restarted.saved_plan_rejected


def test_a_rejected_saved_plan_names_the_decisions_and_reads_that_differ():
    """When the policy decides differently after a restart, the reason names the first
    operations (saved and now), the facts that matched now and the Fabric read that
    changed, in the session and in the action's timings (Fabric round 16)."""

    from sempy_labs.migration._purview_to_fabric import _timings

    ctl, _, fabric = _adopted()
    fabric.connections.clear()
    with _timings.recording("check") as rec:
        restarted = _restart(ctl, fabric)
        assert restarted.saved_plan() is None
    assert restarted.saved_plan_rejected == "policy_decides_differently"
    text = "\n".join(restarted.saved_plan_diagnostics)
    assert "policy differ" in text and "policy decision(s) differ" in text
    assert " -> now " in text and "Fabric read 'connections'" in text
    assert any("saved plan not used" in m for m in rec.messages)
    assert "plan.saved_differs:policy" in rec.phases


def test_an_unreadable_fact_keeps_the_saved_plan_s_decisions():
    """A Fabric read the rules need that fails on restart (throttled, twice) leaves its
    facts unknown: the saved plan is shown with the decisions it was planned with,
    not replaced by a plan built from unknown facts (Fabric round 16)."""

    from sempy_labs.migration._purview_to_fabric._fabric import FabricOperationError

    ctl, _, fabric = _adopted()
    saved = ctl.session.latest_plan()
    calls = []

    def throttled(*args, **kwargs):
        calls.append(1)
        raise FabricOperationError("throttled", "429", 429, 0.01)

    fabric.list_connections = throttled
    restarted = _restart(ctl, fabric)
    plan = restarted.saved_plan()
    assert plan is not None and plan["plan_id"] == saved["plan_id"]
    assert restarted.saved_plan_facts_unread == ["connections"] and len(calls) == 2


def test_policy_decisions_are_the_same_from_the_local_copy_and_a_live_read(
    tmp_path, monkeypatch
):
    """The inventory opened from the notebook's local copy gives exactly the policy's
    decisions and outcomes of a live read, and both accept the saved plan."""

    import threading

    from sempy_labs.migration._purview_to_fabric import _state
    from tests.purview_to_fabric import fakes
    from tests.purview_to_fabric.test_plan_storage import _LocalLakehouse

    pytest.importorskip("deltalake")
    monkeypatch.setattr(_state, "_disk_cache_folder", lambda: str(tmp_path / "kept"))
    monkeypatch.setattr(_state, "MAINTENANCE_IDLE_SECONDS", 0.0)
    folder = str(tmp_path / "lh")
    fabric = fakes.FakeFabric()
    session, _ = fakes.make_session(
        store=_LocalLakehouse(folder), fabric=fabric, fabric_assets=True
    )
    session.connect()
    session.inventory()
    session.plan()
    session.adopt_profile("microsoft-default")

    def kernel():
        store = _LocalLakehouse(folder)
        reads = []
        original = store._read_rows
        store._read_rows = lambda c, m, **k: reads.append(c) or original(c, m, **k)
        again, _ = fakes.make_session(
            store=store,
            fabric=fabric,
            token=session.token_provider,
            migration_id=session.state.migration["migration_id"],
        )
        again.purview_account = session.purview_account
        again.connect()
        plan = again.saved_plan()
        store._maintain_when_idle()
        for thread in threading.enumerate():
            if thread.name == "pv2fab-cache":
                thread.join()
        decided = sorted(r["decision_id"] for r in again.state.policy_overlay.values())
        outcomes = {
            k: (e["outcome"], e["rule"]) for k, e in again._policy_eval.outcomes.items()
        }
        return plan, decided, outcomes, reads

    live = kernel()
    cached = kernel()
    assert "source_objects" in live[3] and "source_objects" not in cached[3]
    assert live[0] is not None and cached[0] is not None
    assert live[1] == cached[1] and live[2] == cached[2]


def test_a_draft_equal_to_the_saved_policy_shows_no_change_in_open_decisions():
    """Live round 2: the simulation said "Open decisions 1 -> 0" and after Save 1 was
    still open. The strip counts the Worklist's open cards; the simulation counted the
    policy's own tally, which can differ. The draft's change is added to the strip's."""

    ctl, widget, _ = hp.domain_scoped_controller()
    ctl.handle({"action": "decide_view", "tab": "worklist"})
    ctl._publish_policy()
    shown = widget.policy["counts"]["decisions"]
    ctl.handle(
        {
            "action": "policy_simulate",
            "draft": ctl.session.policy_value(),
            "sim_seq": 1,
        }
    )
    assert widget.policy["sim"]["counts"]["decisions"] == shown


def test_a_simulation_estimates_against_its_own_baseline_and_save_agrees(monkeypatch):
    """Live round 3: with one open connection decision the policy's estimate counted
    as answered, every concept edit simulated "1 -> 0, -1 Needs you, +1 Automatic"
    with no change affected, yet Save left it open; the save message also said "0
    automatic" beside a strip of 4. Simulation, strip and message now agree."""

    from sempy_labs.migration._purview_to_fabric import _queues as queues
    from sempy_labs.migration._purview_to_fabric._outcomes import five_outcomes

    ctl, widget, _ = hp.controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    ctl.handle({"action": "decide_view", "tab": "worklist"})
    session = ctl.session
    asked = next(
        op
        for op in session.held_plan()["operations"]
        if op["status"] == "needs_decision" and "connection" in queues.questions(op)
    )
    # A rule matched a connection the plan still asks for (live: "no connection
    # matched by endpoint"): the estimate counts it answered, the plan does not.
    record = {
        "choice": "connection",
        "destination": {"value": "12e29b8a-a6f0-5817-ad2b-d86aa1a80604"},
    }
    estimate = policy.simulate_counts

    def with_record(ops, evaluation, *args, **kwargs):
        seen = SimpleNamespace(
            overlay={**evaluation.overlay, (asked["op_id"], "connection"): record},
            outcomes=evaluation.outcomes,
        )
        return estimate(ops, seen, *args, **kwargs)

    monkeypatch.setattr(policy, "simulate_counts", with_record)
    ctl._publish_policy()

    def outcomes(counts):
        return dict(
            {o["key"]: o["count"] for o in five_outcomes(counts)},
            decisions=counts["decisions"],
        )

    shown = outcomes(widget.policy["counts"])
    assert shown["needs"] and shown["decisions"]
    draft = deepcopy(session.policy_value())
    draft.setdefault("mappings", {}).setdefault("concepts", {})["glossary_term"] = {
        "to": "defer",
        "until": "capability:fabric_glossary",
    }
    ctl.handle({"action": "policy_simulate", "draft": draft, "sim_seq": 1})
    assert widget.policy["sim"], widget.status
    assert outcomes(widget.policy["sim"]["counts"]) == shown
    ctl.handle({"action": "policy_save", "draft": draft})
    saved = outcomes(widget.policy["counts"])
    assert saved == shown
    message = widget.status["message"]
    assert f"{saved['automatic']:,} automatic" in message
    assert f"{saved['later']:,} later" in message
