"""Offline checks of the live harness's safety and case discovery (the live suite itself is opt-in)."""

import json

import pytest

from tests.purview_to_fabric.live.harness import LiveConfig, WriteScope

WS, LANDING, OTHER = "w-in-scope", "w-landing", "w-elsewhere"
FABRIC = "https://api.fabric.microsoft.com"


def _scope():
    return WriteScope(
        {
            "workspace_ids": [WS],
            "landing_workspace_ids": [LANDING],
            "create_domain_names": ["Lab Domain"],
            "create_tag_names": ["Lab Tag"],
            "label_ids": ["label-1"],
        }
    )


@pytest.mark.parametrize(
    "method,path,body,allowed",
    [
        ("GET", "/v1/admin/domains", None, True),
        ("PATCH", f"/v1/workspaces/{WS}/items/i1", {"description": "x"}, True),
        ("PATCH", f"/v1/workspaces/{WS}/items/i1", {"displayName": "x"}, False),
        ("PATCH", f"/v1/workspaces/{OTHER}/items/i1", {"description": "x"}, False),
        ("POST", f"//v1/workspaces/{WS}/items/i1/applyTags", {"tags": ["t"]}, True),
        ("POST", f"/v1/workspaces/{OTHER}/items/i1/applyTags", {"tags": ["t"]}, False),
        (
            "POST",
            "/v1/admin/tags/bulkCreateTags",
            {"createTagsRequest": [{"displayName": "Lab Tag"}]},
            True,
        ),
        (
            "POST",
            "/v1/admin/tags/bulkCreateTags",
            {"createTagsRequest": [{"displayName": "Finance"}]},
            False,
        ),
        ("DELETE", "/v1/admin/tags/pre-existing", None, False),
        ("POST", "/v1/admin/domains", {"displayName": "Lab Domain"}, True),
        ("POST", "/v1/admin/domains", {"displayName": "Finance"}, False),
        ("DELETE", "/v1/admin/domains/pre-existing", None, False),
        (
            "POST",
            "/v1/admin/domains/d1/assignWorkspaces",
            {"workspacesIds": [WS]},
            True,
        ),
        (
            "POST",
            "/v1/admin/domains/d1/assignWorkspaces",
            {"workspacesIds": [WS, OTHER]},
            False,
        ),
        (
            "POST",
            "/v1/admin/items/bulkSetLabels",
            {"labelId": "label-1", "items": [{"workspaceId": WS, "id": "i1"}]},
            True,
        ),
        (
            "POST",
            "/v1/admin/items/bulkSetLabels",
            {"labelId": "label-2", "items": [{"workspaceId": WS, "id": "i1"}]},
            False,
        ),
        (
            "POST",
            f"/v1/workspaces/{LANDING}/mirroredDatabases",
            {"displayName": "m"},
            True,
        ),
        ("POST", f"/v1/workspaces/{WS}/mirroredDatabases", {"displayName": "m"}, False),
        (
            "DELETE",
            f"/v1/workspaces/{LANDING}/mirroredDatabases/pre-existing",
            None,
            False,
        ),
        ("POST", f"/v1/workspaces/{LANDING}/items/lh/shortcuts", {"name": "s"}, True),
        ("DELETE", f"/v1/workspaces/{OTHER}/items/lh/shortcuts/Files/s", None, False),
        ("POST", "/v1/connections", {"displayName": "c"}, False),
        ("DELETE", f"/v1/workspaces/{WS}/items/i1", None, False),
    ],
)
def test_the_live_write_guard_allows_only_the_configured_scope(
    method, path, body, allowed
):
    assert _scope().allowed(method, FABRIC + path, body) is allowed


def test_the_live_guard_never_allows_purview_writes():
    scope = _scope()
    base = "https://contoso.purview.azure.com/datamap/api"
    assert scope.allowed("POST", f"{base}/search/query", {})
    assert not scope.allowed("POST", f"{base}/atlas/v2/entity", {})
    assert not scope.allowed("DELETE", f"{base}/atlas/v2/entity/guid/g1", None)
    assert not scope.allowed(
        "POST",
        "https://api.purview-service.microsoft.com/datagovernance/catalog/dataAssets",
        {},
    )


def test_resources_the_run_created_may_be_deleted():
    scope = _scope()

    class Response:
        status_code = 201
        content = b"{}"

        def json(self):
            return {"id": "d-new"}

    scope.record("POST", f"{FABRIC}/v1/admin/domains", Response())
    assert scope.allowed("DELETE", f"{FABRIC}/v1/admin/domains/d-new", None)
    assert not scope.allowed("DELETE", f"{FABRIC}/v1/admin/domains/d-other", None)


def test_purview_reads_are_not_counted_as_writes():
    scope = _scope()

    class Response:
        status_code = 200
        content = b""

    scope.record(
        "POST", "https://contoso.purview.azure.com/datamap/api/search/query", Response()
    )
    scope.record("PATCH", f"{FABRIC}/v1/workspaces/ws/items/i", Response())
    assert [w["method"] for w in scope.writes()] == ["PATCH"]


def test_fabric_reads_that_are_posts_are_allowed_and_not_counted():
    scope = _scope()
    url = f"{FABRIC}/v1/workspaces/any/mirroredDatabases/m/getMirroringStatus"
    assert scope.allowed("POST", url, None)

    class Response:
        status_code = 200
        content = b""

    scope.record("POST", url, Response())
    assert scope.writes() == []


def test_kit_cases_run_in_area_order_then_features(tmp_path):
    document = {
        "facts": {
            "tenant_id": "t",
            "purview_account": "p",
            "operator": "admin",
            "write_scope": {},
        },
        "expected": {
            "feature:mirror_sql": {"a": {}},
            "revert": {"b": {}},
            "standard": {"z": {"order": 2}, "y": {"order": 1}},
        },
    }
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    cases = LiveConfig.load(str(path)).cases()
    assert [(c["area"], c["case"]) for c in cases] == [
        ("standard", "y"),
        ("standard", "z"),
        ("revert", "b"),
        ("feature:mirror_sql", "a"),
    ]


# The case runner, dry-run against the fakes (the tenant replaced by FakeFabric) -----------------
def _dry_run(monkeypatch, spec, facts=None, prepare=None):
    import contextlib
    import copy

    from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
    from tests.purview_to_fabric import fakes
    from tests.purview_to_fabric.live import harness, runner

    fabric, stores = fakes.FakeFabric(), {}
    if prepare:
        prepare(fabric)

    def make_session(config, persona, state_dir, read_cache=None):
        store = stores.setdefault(state_dir, MemoryStateStore())
        return fakes.make_session(
            store=store,
            fabric=fabric,
            fabric_assets=True,
            fabric_read_cache=read_cache,
        )[0]

    def snapshot(config, workspaces=None):
        return copy.deepcopy(
            {
                "items": fabric.items,
                "domains": fabric.domains,
                "tags": fabric.tags,
                "ws": fabric.workspace_domain,
                "workspaces": {},
            }
        )

    monkeypatch.setattr(harness, "make_session", make_session)
    monkeypatch.setattr(harness, "snapshot", snapshot)
    monkeypatch.setattr(
        harness, "as_persona", lambda config, persona: contextlib.nullcontext()
    )
    config = LiveConfig(
        {
            "facts": {
                "tenant_id": fakes.TENANT,
                "purview_account": fakes.ACCOUNT,
                "operator": "admin",
                "write_scope": {
                    "workspace_ids": [fakes.WS_SALES],
                    "create_domain_names": ["Sales", "Sales EMEA"],
                    "create_tag_names": ["finance-certified", "pii"],
                },
                **(facts or {}),
            }
        }
    )
    run = runner.LiveRun(config)
    run.start()
    if isinstance(spec, list):
        return (
            [
                runner.run_case(run, "standard", f"dry-run-{i}", s)
                for i, s in enumerate(spec)
            ],
            fabric,
            run,
        )
    return runner.run_case(run, "standard", "dry-run", spec), fabric


def test_a_case_executes_in_scope_undoes_and_proves_the_restore(monkeypatch):
    result, fabric = _dry_run(
        monkeypatch,
        {
            "execute": {"kinds": ["create_domain", "set_item_description"]},
            "attest_reviews": True,
            "expect": {
                "coverage_complete": True,
                "objects": [{"name": "lh_sales", "op_kind": "set_item_description"}],
            },
        },
    )
    assert result["failures"] == []
    assert result["measurements"]["approved"] >= 2
    assert result["measurements"]["restore_differences"] == 0
    assert {w[0] for w in fabric.writes} >= {"create_domain", "delete_domain"}


def test_a_case_reports_every_unmet_expectation(monkeypatch):
    result, fabric = _dry_run(
        monkeypatch,
        {
            "expect": {
                "coverage_complete": False,
                "min_objects": 10**6,
                "objects": [{"name": "no-such-asset"}],
            }
        },
    )
    assert len(result["failures"]) == 3
    assert fabric.writes == []


def test_a_state_chain_is_undone_as_a_whole(monkeypatch):
    # The kit splits work into cases sharing a state: an earlier "undo: false" case's
    # changes are undone by the state's last case, and the tenant must equal the
    # snapshot taken before the state's first change.
    results, fabric, run = _dry_run(
        monkeypatch,
        [
            {"state": "s", "execute": {"kinds": ["create_domain"]}, "undo": False},
            {"state": "s", "execute": {"kinds": ["set_item_description"]}},
        ],
    )
    assert [r["failures"] for r in results] == [[], []]
    kinds = [w[0] for w in fabric.writes]
    assert kinds.count("create_domain") == kinds.count("delete_domain") >= 1
    assert results[1]["measurements"]["restore_differences"] == 0
    assert not run.states["s"].pending


def test_a_kit_tool_tag_kept_by_an_unproven_use_is_an_expected_outcome(monkeypatch):
    def unreadable(fabric):
        fabric.tag_assignments_readable = False

    result, fabric = _dry_run(
        monkeypatch,
        {"execute": {"kinds": ["create_tag", "apply_item_tags"]}},
        facts={
            "fabric.write_scope_contribution": {
                "create_tag_names": ["finance-certified", "pii"]
            }
        },
        prepare=unreadable,
    )
    assert result["failures"] == []
    assert result["measurements"]["kept_tool_tags"] == ["finance-certified", "pii"]
    assert "unapply_tags" in [w[0] for w in fabric.writes]
    assert "delete_tag" not in [w[0] for w in fabric.writes]


def test_live_locks_are_all_or_nothing_and_released(tmp_path):
    from tests.purview_to_fabric.live.harness import LockSet

    lane_a, lane_b = LockSet(str(tmp_path)), LockSet(str(tmp_path))
    lane_a.acquire(["item:1", "tag:x"])
    with pytest.raises(TimeoutError):
        lane_b.acquire(["item:2", "tag:x"], timeout=0)
    # Nothing of the refused set stays held.
    lane_a.acquire(["item:2"])
    lane_a.release()
    lane_b.acquire(["item:2", "tag:x"], timeout=0)
    assert lane_b.held == {"item:2", "tag:x"}


def test_a_restore_check_covers_only_what_the_state_locked():
    from tests.purview_to_fabric.live.harness import differences, restrict

    def taken(desc_1, desc_2, extra_tags):
        return {
            "domains": [],
            "tags": [{"name": "Lab-Finance"}] + extra_tags,
            "workspaces": {
                "ws": {"domain": None, "items": {"i1": desc_1, "i2": desc_2}},
                "land": {"items": {"m": 1}},
            },
        }

    keys = {"item:i1", "tag:lab-finance"}
    before = taken("a", "b", [])
    # Another lane changed item i2 and created another tag meanwhile.
    after = taken("a", "changed elsewhere", [{"name": "Other"}])
    assert differences(restrict(before, keys), restrict(after, keys)) == []
    after["workspaces"]["ws"]["items"]["i1"] = "left behind"
    assert differences(restrict(before, keys), restrict(after, keys))


def test_names_that_existed_before_the_run_are_never_created():
    scope = WriteScope(
        {
            "create_domain_names": ["Finance", "Lab Domain"],
            "create_tag_names": ["PII", "Lab Tag"],
        }
    )
    scope.protect(["finance"], ["PII"])
    assert not scope.may_create_domain("Finance") and scope.may_create_domain(
        "Lab Domain"
    )
    assert not scope.allowed(
        "POST", f"{FABRIC}/v1/admin/domains", {"displayName": "Finance"}
    )
    assert not scope.allowed(
        "POST",
        f"{FABRIC}/v1/admin/tags/bulkCreateTags",
        {"createTagsRequest": [{"displayName": "PII"}]},
    )
    assert scope.allowed(
        "POST",
        f"{FABRIC}/v1/admin/tags/bulkCreateTags",
        {"createTagsRequest": [{"displayName": "Lab Tag"}]},
    )
