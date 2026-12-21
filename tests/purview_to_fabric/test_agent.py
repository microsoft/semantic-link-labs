"""AI agents and scripts working through the Python API, reviewed by a person in the tool."""

import json
import time
from types import SimpleNamespace

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric import _widget
from sempy_labs.migration._purview_to_fabric._agent import (
    READ_MODELS,
    PurviewToFabricSession,
)
from sempy_labs.migration._purview_to_fabric._proposals import (
    PlanContext,
    ProposalError,
)
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes
from tests.purview_to_fabric.test_widget import _stand_in


def _shared():
    """An agent and a person on the same migration (same identity, same state)."""

    store, fabric = MemoryStateStore(), fakes.FakeFabric()
    session, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    session.connect()
    agent = PurviewToFabricSession(session, agent="Test Agent", model="model-1")
    agent.inventory()

    def factory(form):
        human, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
        return human

    widget = _stand_in()
    controller = _widget.MigrationController(widget, factory, lambda: [], lambda ws: [])
    return agent, controller, widget, store, fabric


def _connect(controller):
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    controller.handle({"action": "plan"})


def _needs_domain_choice(agent):
    rows = agent.query(
        "operations", filters={"kind": "create_domain", "status": "needs_decision"}
    )["rows"]
    return next(r for r in rows if r.get("choice_aspect") == "reuse")


def test_an_agent_proposes_and_a_person_accepts_or_rejects_in_the_tool():
    agent, controller, widget, store, fabric = _shared()
    summary = agent.plan()
    assert summary["needs_decision"] > 0 and summary["stats"]["total"] > 0
    domain = _needs_domain_choice(agent)
    ready = agent.query("operations", filters={"status": "ready"})["rows"]
    proposal = agent.propose(
        [
            {"intent": "choice", "op_id": domain["op_id"], "value": "defer"},
            {"intent": "wave", "op_id": ready[0]["op_id"], "value": "Wave 1"},
            {
                "intent": "note",
                "op_id": domain["op_id"],
                "value": "The CFO team owns Finance.",
            },
        ],
        rationale="Finance already exists in Fabric.",
        title="Domains",
    )
    assert proposal["by_status"] == {"open": 3} and fabric.writes == []
    agent.request_review(
        "Please review the domain suggestions.", proposal["proposal_id"]
    )
    # Nothing in the plan changed yet.
    assert agent.explain(domain["op_id"])["operation"]["choice"] is None

    _connect(controller)
    assert widget.suggestions["open_total"] == 3
    assert widget.suggestions["review_requests"][0]["agent"] == "Test Agent"
    rows = {r["intent"]: r for r in widget.view_suggestions["rows"]}
    assert rows["choice"]["current"] is None and rows["choice"]["proposed"] == "defer"
    assert (
        rows["choice"]["agent"] == "Test Agent" and rows["choice"]["model"] == "model-1"
    )

    key = lambda r: f"{r['proposal_id']}|{r['change_id']}"  # noqa: E731
    controller.handle(
        {"action": "suggestion_reject", "items": [key(rows["wave"])], "reason": "Later"}
    )
    controller.handle(
        {
            "action": "suggestion_accept",
            "items": [key(rows["choice"]), key(rows["note"])],
        }
    )
    assert "Accepted 2 suggestion(s)" in widget.status["message"]
    accepted = next(r for r in controller.rows if r["op_id"] == domain["op_id"])
    assert accepted["choice"] == "defer" and accepted["status"] == "deferred"
    assert widget.suggestions["open_total"] == 0

    state = controller.session.state
    decision = next(
        d for d in state.records("decisions") if d["source_key"] == domain["op_id"]
    )
    provenance = decision["provenance"]
    assert provenance["actor"] == "adi@contoso.com" and "via" not in provenance
    assert provenance["suggested"]["provenance"]["agent"] == "Test Agent"
    assert provenance["suggested"]["accepted_by"] == "adi@contoso.com"
    record = state.get("proposals", proposal["proposal_id"])
    assert record["status"] == contract.PROPOSAL_DONE
    assert {c["intent"]: c["status"] for c in record["changes"]} == {
        "choice": "accepted",
        "wave": "rejected",
        "note": "accepted",
    }
    comments = [c for c in state.records("comments") if c["subject"] == domain["op_id"]]
    assert comments[0]["provenance"]["agent"] == "Test Agent"
    controller.handle({"action": "detail", "op_id": domain["op_id"]})
    assert widget.detail["operation"]["choice"] == "defer"
    shown = controller._with_comments(
        next(r for r in controller.rows if r["op_id"] == domain["op_id"])
    )
    assert (
        shown["comments_total"] == 1
        and shown["comments"][0]["text"] == "The CFO team owns Finance."
    )

    seen = widget.suggestions["review_requests"][0]["comment_id"]
    controller.handle({"action": "review_seen", "comment_id": seen})
    assert widget.suggestions["review_total"] == 0

    # The agent sees the person's review without reconnecting.
    assert agent.proposals(status=None)["rows"][0]["by_status"] == {
        "accepted": 2,
        "rejected": 1,
    }
    agent.plan()
    assert agent.explain(domain["op_id"])["operation"]["choice"] == "defer"
    assert agent.status()["open_review_requests"] == 0


def test_direct_changes_are_recorded_with_the_agents_provenance():
    agent, controller, widget, *_ = _shared()
    agent.plan()
    op = agent.query("operations", filters={"status": "ready"})["rows"][0]
    agent.organize(
        [op["op_id"]], wave="Wave 2", priority="high", rationale="Sales first."
    )
    explained = agent.explain(op["op_id"])
    assert explained["operation"]["wave"] == "Wave 2"
    via = {d["aspect"]: d["via"] for d in explained["decisions"]}
    assert via["wave"] == {"via": "agent", "agent": "Test Agent", "model": "model-1"}
    _connect(controller)
    timeline = [
        t for t in controller._lists["activity"] if t["kind"] == "changes_recorded"
    ]
    assert timeline and timeline[0]["actor"] == "adi@contoso.com via Test Agent"


@pytest.mark.parametrize(
    "change, reason",
    [
        ({"intent": "approve", "op_id": "x"}, "Unknown intent"),
        ({"intent": "attest", "op_id": "x", "value": True}, "Unknown intent"),
        ({"intent": "include", "op_id": "no-such-op", "value": False}, "No operation"),
        ({"intent": "include", "op_id": "{ready}", "value": "no"}, "true or false"),
        (
            {"intent": "choice", "op_id": "{domain}", "value": "bogus"},
            "not one of the offered",
        ),
        ({"intent": "value", "op_id": "{domain}", "value": ""}, "must not be empty"),
        (
            {
                "intent": "input",
                "op_id": "{domain}",
                "aspect": "connection",
                "value": "x",
            },
            "takes no input",
        ),
        (
            {"intent": "priority", "op_id": "{ready}", "value": "urgent"},
            "Priority level",
        ),
        (
            {"intent": "assign", "op_id": "{ready}", "value": {"object_id": "nobody"}},
            "role on the migration",
        ),
        ({"intent": "match", "source_key": "nope", "value": None}, "asset matching"),
    ],
)
def test_invalid_changes_are_rejected_with_reasons(change, reason):
    agent, *_ = _shared()
    agent.plan()
    ids = {
        "{ready}": agent.query("operations", filters={"status": "ready"})["rows"][0][
            "op_id"
        ],
        "{domain}": _needs_domain_choice(agent)["op_id"],
    }
    change = {k: ids.get(v, v) if isinstance(v, str) else v for k, v in change.items()}
    with pytest.raises(ProposalError) as raised:
        agent.propose([change], rationale="Test.")
    assert reason in raised.value.reasons[0]["reason"]
    with pytest.raises(ProposalError):
        agent.change([change])
    assert agent.proposals()["total"] == 0


def test_valid_changes_can_be_proposed_without_the_invalid_ones():
    agent, *_ = _shared()
    agent.plan()
    op = agent.query("operations", filters={"status": "ready"})["rows"][0]["op_id"]
    result = agent.propose(
        [
            {"intent": "wave", "op_id": op, "value": "Wave 1"},
            {"intent": "wave", "op_id": op, "value": "Wave 2"},
            {"intent": "include", "op_id": "missing", "value": False},
        ],
        rationale="Partial.",
        strict=False,
    )
    assert result["changes"] == 1
    assert {s["reason"][:7] for s in result["skipped"]} == {"Change ", "No oper"}


def test_accepting_a_suggestion_voids_the_approvals_it_changes():
    agent, controller, widget, *_ = _shared()
    _connect(controller)
    controller.handle(
        {"action": "approve", "ready_digest": widget.plan["ready_digest"]}
    )
    approved = [r["op_id"] for r in controller.rows if r["approval"] == "approved"]
    assert approved
    agent.plan()
    agent.propose(
        [{"intent": "wave", "op_id": approved[0], "value": "Wave 9"}],
        rationale="Move it.",
    )
    controller.handle({"action": "plan"})
    proposal = widget.suggestions["proposals"][0]
    controller.handle(
        {
            "action": "suggestion_accept",
            "proposal_id": proposal["proposal_id"],
            "digest": "stale",
        }
    )
    assert "changed since it was shown" in widget.status["message"]
    controller.handle(
        {
            "action": "suggestion_accept",
            "proposal_id": proposal["proposal_id"],
            "digest": proposal["open_digest"],
        }
    )
    row = next(r for r in controller.rows if r["op_id"] == approved[0])
    assert row["wave"] == "Wave 9" and row["approval"] == "stale"


def test_the_agent_api_has_no_approve_or_execute():
    agent, *_ = _shared()
    for name in (
        "approve",
        "execute",
        "approve_undo",
        "execute_undo",
        "accept_changes",
    ):
        assert not hasattr(agent, name)
        with pytest.raises(AttributeError, match="stay with a person"):
            getattr(agent, name)
    public = {n for n in dir(PurviewToFabricSession) if not n.startswith("_")}
    assert not {n for n in public if "approv" in n or "execut" in n or "accept" in n}


def test_read_models_are_derived_from_the_state_and_rewritable():
    agent, controller, widget, store, _ = _shared()
    agent.plan()
    agent.propose(
        [
            {
                "intent": "wave",
                "op_id": agent.query("operations")["rows"][0]["op_id"],
                "value": "W",
            }
        ],
        rationale="R.",
    )
    agent.comment("migration", "Starting the review.")
    written = agent.refresh_read_models()
    state = agent._session.state
    snapshot = state.latest_snapshot()
    mid = state.migration["migration_id"]
    objects = store.read_models[(mid, "objects")]
    assert len(objects) == len(
        state.records("source_objects", snapshot_id=snapshot["snapshot_id"])
    )
    operations = store.read_models[(mid, "operations")]
    assert {o["op_id"] for o in operations} == {
        op["op_id"] for op in agent._context().plan["operations"]
    }
    assert written["proposals"]["rows"] == 1 and written["comments"]["rows"] == 1
    for name, rows in agent.read_models().items():
        for row in rows:
            assert set(row) == set(READ_MODELS[name])
            json.dumps(row)


def test_lakehouse_tables_work_through_deltalake_outside_fabric(tmp_path):
    """Outside Fabric the state and read models are read and written with deltalake."""

    pytest.importorskip("deltalake")
    from sempy_labs.migration._purview_to_fabric._state import LakehouseStateStore

    class LocalOneLake(LakehouseStateStore):
        def __init__(self):
            self.description = "local test lakehouse"
            self.onelake_token = lambda: "token"
            self._schema = ""
            self._lease_table_ready = False

        def _table_path(self, table):
            return str(tmp_path / table)

        def _storage_options(self):
            return None

    store = LocalOneLake()
    session, _ = fakes.make_session(store=store, fabric_assets=True)
    session.connect()
    session.inventory()
    agent = PurviewToFabricSession(session, agent="Test Agent")
    agent.plan()
    agent.comment("migration", "Hello.")
    loaded = store.load(session.state.migration["migration_id"])
    assert loaded.records("comments")[0]["provenance"]["agent"] == "Test Agent"
    assert len(loaded.records("source_objects")) == len(
        session.state.records("source_objects")
    )
    agent.refresh_read_models()
    agent.comment("migration", "Again.")
    agent.refresh_read_models()
    from deltalake import DeltaTable

    rows = DeltaTable(str(tmp_path / "purview_migration_v_comments")).to_pandas()
    assert sorted(rows["text"]) == ["Again.", "Hello."]
    with pytest.raises(Exception, match="Execution runs in a Fabric notebook"):
        store.claim("m", "op", "owner", "actor")


def test_queries_and_review_packets_stay_small_at_scale():
    agent, *_ = _shared()
    agent.plan()
    agent._objects = [
        {
            "object_key": f"data_map:column:{i}",
            "object_type": "column" if i % 4 else "asset",
            "name": f"customer_{i}" if i % 7 == 0 else f"col_{i}",
            "qualified_name": f"mssql://server/db/t{i // 50}#c{i}",
            "disposition": None if i % 4 else "Execute",
        }
        for i in range(130_000)
    ]
    started = time.perf_counter()
    page = agent.query(
        "objects", filters={"object_type": "column"}, search="customer", limit=500
    )
    assert page["total"] == sum(1 for i in range(130_000) if i % 4 and i % 7 == 0)
    assert len(page["rows"]) == 500 and page["next_offset"] == 500
    last = agent.query("assets", offset=32_400, limit=1000)
    assert (
        last["total"] == 32_500
        and len(last["rows"]) == 100
        and last["next_offset"] is None
    )
    assert time.perf_counter() - started < 10
    assert len(json.dumps(page)) < 200_000

    ctx = agent._context()
    small = ctx.plan["operations"]
    ops = []
    for n in range(600):
        for op in small:
            ops.append(dict(op, op_id=f"{op['op_id']}#{n}", depends_on=[]))
    agent._ctx = PlanContext(agent._session, dict(ctx.plan, operations=ops))
    seen = []
    offset = 0
    while offset is not None:
        packets = agent.review_packets(
            by="workspace", max_chars=6000, offset=offset, limit=20
        )
        for packet in packets["rows"]:
            assert len(json.dumps(packet)) <= 6000 or packet["parts"] == 1
            seen += [
                o["op_id"]
                for k in ("needs_decision", "conflicts", "operations")
                for o in packet.get(k, [])
            ]
        offset = packets["next_offset"]
    assert sorted(seen) == sorted(o["op_id"] for o in ops)


def test_widget_inbox_pages_large_proposals():
    agent, controller, widget, *_ = _shared()
    agent.plan()
    op_ids = [r["op_id"] for r in agent.query("operations", limit=1000)["rows"]]
    for n in range(3):
        agent.propose(
            [
                {"intent": "note", "op_id": op, "value": f"Note {n} on {op}"}
                for op in op_ids
            ],
            rationale=f"Batch {n}.",
        )
    _connect(controller)
    assert widget.suggestions["open_total"] == 3 * len(op_ids)
    assert len(widget.view_suggestions["rows"]) <= _widget.PAGE_ROWS
    first = widget.suggestions["proposals"][0]
    controller.handle(
        {"action": "view", "view": "suggestions", "proposal_id": first["proposal_id"]}
    )
    assert {r["proposal_id"] for r in widget.view_suggestions["rows"]} == {
        first["proposal_id"]
    }
    assert all(
        len(json.dumps(getattr(widget, n))) <= _widget.PAGE_BYTES
        for n in ("suggestions", "view_suggestions")
    )


def test_public_entry_point_is_exported():
    from sempy_labs.migration import purview_to_fabric_session

    assert callable(purview_to_fabric_session)
    with pytest.raises(ValueError, match="purview_auth"):
        purview_to_fabric_session("contoso", purview_auth="password")


def test_outside_fabric_a_credential_workspace_and_lakehouse_are_required(monkeypatch):
    import importlib

    from sempy_labs.migration._purview_to_fabric import _agent

    real = importlib.import_module

    def no_fabric(name, *args, **kwargs):
        if name == "notebookutils":
            raise ImportError(name)
        return real(name, *args, **kwargs)

    monkeypatch.setattr(importlib, "import_module", no_fabric)
    with pytest.raises(ValueError, match="credential="):
        _agent.purview_to_fabric_session("contoso", workspace="w", lakehouse="l")
    with pytest.raises(ValueError, match="both workspace and lakehouse"):
        _agent.purview_to_fabric_session("contoso", credential=SimpleNamespace())


def test_secrets_in_suggestions_and_comments_are_redacted():
    agent, *_ = _shared()
    agent.plan()
    op = agent.query("operations", filters={"status": "ready"})["rows"][0]["op_id"]
    secret = "AccountKey=abcdEFGH1234567890abcdEFGH1234567890abcd=="
    agent.propose(
        [{"intent": "wave", "op_id": op, "value": "W", "rationale": f"uses {secret}"}],
        rationale=f"Because password=hunter2 and {secret}",
        evidence=secret,
    )
    agent.comment(op, f"The key is {secret}")
    stored = json.dumps(
        agent._session.state.records("proposals")
        + agent._session.state.records("comments")
    )
    assert "hunter2" not in stored and "abcdEFGH1234" not in stored
    assert stored.count("<redacted>") >= 5


def test_hidden_work_is_reopened_not_included_and_rules_need_a_person():
    agent, *_ = _shared()
    agent.plan()
    op = agent.query("operations", filters={"status": "ready"})["rows"][0]["op_id"]
    agent.change([{"intent": "review", "op_id": op, "value": {"status": "deferred"}}])
    agent.plan()
    row = agent.query("operations", filters={"op_id": op})["rows"][0]
    assert row["queue"] == "hidden" and row["review"]["status"] == "deferred"
    with pytest.raises(ProposalError) as hidden:
        agent.change([{"intent": "include", "op_id": op, "value": True}])
    assert "reopen it" in hidden.value.reasons[0]["reason"]
    assert (
        "acknowledged"
        not in agent.explain(
            agent.query("operations", filters={"status": "ready"})["rows"][0]["op_id"]
        )["allowed"]["review"]["status"]
    )
    rule = {
        "name": "R",
        "criteria": {"kind": row["kind"]},
        "action": {"intent": "wave", "value": "W"},
    }
    with pytest.raises(ProposalError) as direct:
        agent.change([{"intent": "rule", "value": rule}])
    assert "applied by a person" in direct.value.reasons[0]["reason"]
    assert (
        agent.propose([{"intent": "rule", "value": rule}], rationale="Group it.")[
            "changes"
        ]
        == 1
    )


def test_a_given_credential_is_asked_once_per_scope():
    """AzureCliCredential starts a process per token (seen: 18 requests, 32 s)."""

    import time
    from types import SimpleNamespace

    from sempy_labs.migration._purview_to_fabric._agent import _ReusedTokens

    asked = []

    class Credential:
        def get_token(self, *scopes, **kwargs):
            asked.append((scopes, kwargs))
            expires = time.time() + (100 if "short" in scopes else 3600)
            return SimpleNamespace(token=f"t{len(asked)}", expires_on=expires)

    reused = _ReusedTokens(Credential())
    for _ in range(3):
        reused.get_token("pbi", claims=None, tenant_id=None, enable_cae=False)
    reused.get_token("storage")
    assert [s for s, _ in asked] == [("pbi",), ("storage",)]
    reused.get_token("short")
    reused.get_token("short")  # expires within 5 minutes: asked again
    reused.get_token("pbi", claims="x")  # anything special is passed through
    assert len(asked) == 5 and asked[-1] == (("pbi",), {"claims": "x"})


def test_rejecting_a_suggestion_that_is_already_closed_says_nothing_was_rejected():
    # Live round 2: a second click on a closed proposal read "Rejected 0 suggestion(s)".
    agent, controller, widget, store, fabric = _shared()
    agent.plan()
    ready = agent.query("operations", filters={"status": "ready"})["rows"]
    agent.propose(
        [{"intent": "wave", "op_id": ready[0]["op_id"], "value": "Wave 1"}],
        rationale="Batch the first ready change.",
        title="Waves",
    )
    _connect(controller)
    row = widget.view_suggestions["rows"][0]
    reject = {
        "action": "suggestion_reject",
        "items": [f"{row['proposal_id']}|{row['change_id']}"],
    }
    controller.handle(reject)
    assert widget.status["message"].startswith("Rejected 1 suggestion(s)")
    controller.handle(reject)
    assert "Rejected 0" not in widget.status["message"]
    assert widget.status["message"].startswith("Nothing was rejected")
