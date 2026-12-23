"""Helpers for the multi-round scenario suites (evolution and revert).

Purview changes are layered onto a ``FakeSession`` with ``fakes.patch_route``, so
each helper composes with earlier ones; Fabric changes are made directly on a
``FakeFabric``. Nothing here reaches a network.
"""

import collections
import json
from typing import Any, Callable, Dict, Iterable, List, Optional

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._effects import dispatch_record
from sempy_labs.migration._purview_to_fabric._planning import split_generation
from tests.purview_to_fabric import fakes

LH = f"{fakes.WS_SALES}/{fakes.ITEM_LH}"
DS = f"{fakes.WS_SALES}/{fakes.ITEM_DS}"
OPS_ITEM = f"{fakes.WS_SALES}/{fakes.ITEM_OTHER}"
SALES = f"domain|unified_catalog:governance_domain:{fakes.DOMAIN_SALES}"
EMEA = f"domain|unified_catalog:governance_domain:{fakes.DOMAIN_EMEA}"
FIN = f"domain|unified_catalog:governance_domain:{fakes.DOMAIN_FIN}"
WS = f"workspace_domain|{fakes.WS_SALES}"
DESC_LH = f"item_description|{LH}"
DESC_DS = f"item_description|{DS}"
DESC_OPS = f"item_description|{OPS_ITEM}"
TAGS_LH = f"item_tags|{LH}"
LABEL_LH = f"item_label|{LH}"
LABEL_DS = f"item_label|{DS}"
TAG_FIN = "tag|finance-certified"
TAG_PII = "tag|pii"
TAG_GOLD = "tag|gold"
SQL = "mirror|azuresqldatabase|contoso.database.windows.net|sales"
START = "mirror_start|azuresqldatabase|contoso.database.windows.net|sales"
LAKE = "shortcut|data_map:asset:g-lake"
SQL_PREREQS = ("identity", "grants", "network", "target_protection")


# -- Purview changes -----------------------------------------------------------------------------
def edit_entity(http, guid: str, change: Callable[[Dict[str, Any]], None]) -> None:
    """Apply ``change(entity)`` to a Data Map entity in every later bulk read."""

    def transform(payload):
        for entity in payload["entities"]:
            if entity["guid"] == guid:
                change(entity)
        return payload

    fakes.patch_route(http, "GET", "/entity/bulk", transform)


def set_attribute(http, guid: str, name: str, value: Any) -> None:
    edit_entity(http, guid, lambda e: e["attributes"].__setitem__(name, value))


def set_entity_labels(http, guid: str, labels: List[str]) -> None:
    edit_entity(http, guid, lambda e: e.__setitem__("labels", list(labels)))


def add_entity(http, entity: Dict[str, Any]) -> None:
    """A new Data Map asset: found by search (last page) and returned by bulk reads."""

    def bulk(payload):
        payload["entities"].append(dict(entity))
        return payload

    def search(payload):
        if payload.get("value") and not payload.get("continuationToken"):
            payload["value"].append({"id": entity["guid"]})
        return payload

    fakes.patch_route(http, "GET", "/entity/bulk", bulk)
    fakes.patch_route(http, "POST", "/search/query", search)


def remove_entity(http, guid: str) -> None:
    """The asset was deleted in Purview: neither searched nor returned any more."""

    def bulk(payload):
        payload["entities"] = [e for e in payload["entities"] if e["guid"] != guid]
        return payload

    def search(payload):
        payload["value"] = [h for h in payload.get("value") or [] if h["id"] != guid]
        return payload

    fakes.patch_route(http, "GET", "/entity/bulk", bulk)
    fakes.patch_route(http, "POST", "/search/query", search)
    remove_uc_assets(http, lambda a: (a.get("source") or {}).get("assetId") == guid)


def move_uc_asset(http, source_guid: str, domain_id: str) -> None:
    """Move the Unified Catalog data asset of a Data Map asset to another domain."""

    def transform(payload):
        for asset in payload.get("value") or []:
            if (asset.get("source") or {}).get("assetId") == source_guid:
                asset["domain"] = domain_id
        return payload

    fakes.patch_route(http, "GET", "/dataAssets", transform)


def remove_uc_assets(http, predicate) -> None:
    def transform(payload):
        payload["value"] = [a for a in payload.get("value") or [] if not predicate(a)]
        return payload

    fakes.patch_route(http, "GET", "/dataAssets", transform)


def edit_domains(http, change: Callable[[List[Dict[str, Any]]], List[Dict[str, Any]]]):
    fakes.patch_route(
        http, "GET", "/businessdomains", lambda p: dict(p, value=change(p["value"]))
    )


def ops_dashboard_entity(description: str = "Operations dashboard") -> Dict[str, Any]:
    """A Purview asset for the 'Ops' dashboard that the first inventory did not have."""

    entity = fakes._entity(
        "g-ops",
        "powerbi_dashboard",
        "Ops",
        f"{fakes.PORTAL}/{fakes.WS_SALES}/dashboards/{fakes.ITEM_OTHER}",
        labels=["finance-certified"],
    )
    entity["attributes"]["description"] = description
    return entity


# -- Fabric fakes ----------------------------------------------------------------------------------
class ScenarioFabric(fakes.FakeFabric):
    """``FakeFabric`` that answers reads of a deleted mirror as Fabric does (404)."""

    def get_mirroring_status(self, workspace_id, item_id):
        if item_id not in self.mirrors:
            raise fakes.fabric_error("not_found", 404)
        return super().get_mirroring_status(workspace_id, item_id)


class DefaultLabelFabric(ScenarioFabric):
    """A tenant whose default-label policy stamps a protected label on every new item.

    Existing items already carry ``existing`` labels (by item ID) before the tool acts.
    """

    def __init__(self, default_label=fakes.LABEL_CONFIDENTIAL, existing=None, **kw):
        super().__init__(**kw)
        self.default_label = default_label
        self.item_labels.update(existing or {})

    def create_mirrored_database(self, workspace_id, name, definition):
        created = super().create_mirrored_database(workspace_id, name, definition)
        self.item_labels[created["id"]] = self.default_label
        return created


# -- Session helpers -------------------------------------------------------------------------------
def ops(plan_or_session) -> Dict[str, Dict[str, Any]]:
    plan = (
        plan_or_session if isinstance(plan_or_session, dict) else plan_or_session.plan()
    )
    return {op["op_id"]: op for op in plan["operations"]}


def writes(fabric, kind: Optional[str] = None) -> List[tuple]:
    return [w for w in fabric.writes if kind is None or w[0] == kind]


def task(session, task_id: str) -> Optional[Dict[str, Any]]:
    return session.state.get("tasks", task_id)


def attest_blocked(session, plan) -> Dict[str, Any]:
    """Record an authorized review for each reversal that waits only for one."""

    for op in plan["operations"]:
        if any("record the review" in b for b in op["blockers"]):
            session.decide(op["op_id"], "attest", True)
    return session.plan_undo()


def undo(session, task_ids: Iterable[str], attest: bool = True, decisions=None):
    """Plan, review, approve and execute the undo of ``task_ids``; returns (plan, summary).

    ``decisions`` maps ``(subject, aspect)`` to a value recorded before approval.
    """

    plan = session.plan_undo(list(task_ids))
    if attest:
        plan = attest_blocked(session, plan)
    for (subject, aspect), value in (decisions or {}).items():
        session.decide(subject, aspect, value)
        plan = session.plan_undo()
    session.approve_undo()
    return plan, session.execute_undo()


def by_reverses(plan) -> Dict[str, Dict[str, Any]]:
    return {op["reverses"]: op for op in plan["operations"]}


def fabric_state(fabric) -> str:
    """A comparable dump of everything a reversal could touch in the fake tenant."""

    return json.dumps(
        {
            "domains": fabric.domains,
            "workspace_domain": fabric.workspace_domain,
            "items": fabric.items,
            "tags": fabric.tags,
            "labels": fabric.item_labels,
            "shortcuts": sorted(map(str, fabric.shortcuts.items())),
            "mirrors": {
                k: (m["status"], m["definition"]) for k, m in fabric.mirrors.items()
            },
            "storage": fabric.storage,
        },
        sort_keys=True,
        default=str,
    )


# -- Invariants ---------------------------------------------------------------------------------------
def assert_plan_well_formed(plan) -> None:
    """One operation per base operation; no duplicate operation IDs."""

    ids = [op["op_id"] for op in plan["operations"]]
    assert len(ids) == len(set(ids)), "duplicate operation IDs"
    bases = [
        op.get("base_op") or split_generation(op["op_id"])[0]
        for op in plan["operations"]
    ]
    duplicated = [b for b, n in collections.Counter(bases).items() if n > 1]
    assert not duplicated, f"several generations of one operation planned: {duplicated}"


def assert_no_duplicate_writes(fabric) -> None:
    """No identical write was ever repeated (a completed change is never redone).

    ``set_label`` records carry no item, so label writes are checked per task instead
    (see :func:`assert_history_consistent`).
    """

    counted = collections.Counter(w for w in fabric.writes if w[0] != "set_label")
    repeated = [w for w, n in counted.items() if n > 1]
    assert not repeated, f"repeated writes: {repeated}"
    created = [w[1] for w in fabric.writes if w[0] in ("create_domain", "create_tag")]
    assert len(created) == len(set(created)), f"created twice: {created}"


def assert_history_consistent(session) -> None:
    """Each generation chain is contiguous and supersedes its predecessor (AC-13.2)."""

    chains: Dict[str, List[int]] = {}
    written: Dict[str, List[str]] = {}
    for record in session.state.records("tasks"):
        dispatched = dispatch_record(record)
        if record.get("status") in (contract.APPLIED, contract.REVERSED) and dispatched:
            base = split_generation(record["task_id"])[0]
            written.setdefault(base, []).append(
                (
                    split_generation(record["task_id"])[1],
                    contract.payload_hash(
                        [dispatched.get("destination"), dispatched.get("after")]
                    ),
                )
            )
        if record["task_id"].startswith("undo|"):
            assert record.get("reverses"), record["task_id"]
            continue
        base, generation = split_generation(record["task_id"])
        chains.setdefault(base, []).append(generation)
        if generation > 1:
            assert record.get("supersedes") == (
                base if generation == 2 else f"gen{generation - 1}|{base}"
            ), record["task_id"]
    for base, generations in chains.items():
        assert sorted(generations) == list(range(1, len(generations) + 1)), base
    for base, entries in written.items():
        hashes = [h for _, h in sorted(entries)]
        # Consecutive generations never write the same change twice.
        assert all(
            a != b for a, b in zip(hashes, hashes[1:])
        ), f"duplicate task: {base}"
    for record in session.state.records("tasks"):
        if record.get("status") == contract.REVERSED:
            undo_task = task(session, record["reversed_by"])
            assert undo_task and undo_task["reverses"] == record["task_id"]


def assert_round_invariants(session, fabric) -> None:
    assert_plan_well_formed(session.plan())
    assert_no_duplicate_writes(fabric)
    assert_history_consistent(session)
