"""Scale scenarios (NFR-04): no object is silently omitted or repeated at a size boundary.

Synthetic estates of 1k, 10k and about 50k objects (Data Map assets plus columns
and every definition scope) run offline through inventory, coverage and planning.
Asset counts sit on and beside the Data Map search page (1000 hits): 1,000 is an
exact multiple (served with a trailing continuation token and an empty last
page), 10,001 is one more and 46,999 one less. The definition scopes sit on their
own page boundaries, and a small-page matrix covers each paginator's edges.

Timings are printed (run with ``-s``) and recorded with ``record_property``. A
250k estate and a 50k plan are opt-in: mark ``scale`` and ``PV2FAB_SCALE=1``.
"""

import math
import os
import time
import gc
import tracemalloc
from dataclasses import dataclass
from typing import Any, Dict, Optional

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._matching import MATCHED
from tests.purview_to_fabric.estate import (
    ASSET_TYPES,
    build_estate,
    make_estate_session,
)

SEARCH_PAGE = 1000  # what the engine requests and the most the service returns
BULK_BATCH = 100  # entity/bulk batch the engine reads
# The 50k estate has 46,999 assets: about 50k objects with its columns and definitions.
SIZES = {"1k": 1_000, "10k": 10_001, "50k": 46_999}
# Collections ($skipToken, 100 per page) one over a page, Unified Catalog terms
# (skip/top, 100) exactly on one, critical data elements one under. The glossary's
# limit/offset boundary is covered by the small-page matrix below.
DEFINITIONS = dict(collections=201, glossary_terms=50, uc_terms=100, cdes=99)
# Complexity, not speed: per-object CPU time may grow at most 3x from one size to the
# next (about 10x more objects), while quadratic work grows it about 7x or more.
# CPU time after a full collection, best of the repeats, so a loaded machine or a
# garbage-collection pause cannot fail the bound. Per-object peak memory stays under 64 KiB.
LINEAR_SLACK = 3.0
PLAN_REPEATS = 2
MAX_PEAK_BYTES_PER_OBJECT = 64 * 1024
MIN_SECONDS = 0.05  # floor for the smallest run, so timer noise cannot fail a bound

opt_in = pytest.mark.skipif(
    os.environ.get("PV2FAB_SCALE", os.environ.get("P2F_SCALE")) != "1",
    reason="opt-in load test: set PV2FAB_SCALE=1",
)


@dataclass
class Run:
    estate: Any
    session: Any
    http: Any
    snapshot: Dict[str, Any]
    coverage: Dict[str, Any]
    seconds: float
    plan: Optional[Dict[str, Any]] = None
    plan_seconds: Optional[float] = None
    generate_seconds: Optional[float] = None

    @property
    def objects(self) -> int:
        return self.coverage["total_objects"]

    def plan_once(self) -> Dict[str, Any]:
        if self.plan is None:
            self.plan, self.plan_seconds = _cpu(self.session.plan)
        return self.plan

    def plan_cpu(self) -> float:
        """Best CPU time of repeated plans (planning changes nothing, so repeats are equal)."""

        self.plan_once()
        best = min(_cpu(self.session.plan)[1] for _ in range(PLAN_REPEATS))
        return min(best, self.plan_seconds)


def _cpu(fn):
    gc.collect()
    start = time.process_time()
    result = fn()
    return result, time.process_time() - start


def _inventory(estate, **source_options):
    session, http = make_estate_session(estate, **source_options)
    session.connect()
    session.preflight()
    (snapshot, coverage), seconds = _cpu(
        lambda: (session.inventory(), session.coverage())
    )
    return Run(estate, session, http, snapshot, coverage, seconds)


@pytest.fixture(scope="module")
def runs():
    cache: Dict[str, Run] = {}

    def get(label: str, assets: Optional[int] = None) -> Run:
        if label not in cache:
            start = time.perf_counter()
            estate = build_estate(
                assets or SIZES[label],
                columns_every=10,
                trailing_token=label == "1k",
                **DEFINITIONS,
            )
            generated = time.perf_counter() - start
            cache[label] = _inventory(estate)
            cache[label].generate_seconds = generated
        return cache[label]

    yield get
    print(
        "\n| Estate | Assets | Objects | Generate (s) | Inventory + coverage (s) | us/object | Plan (s) |"
    )
    print("|---|---|---|---|---|---|---|")
    for label, run in cache.items():
        plan = f"{run.plan_seconds:.2f}" if run.plan_seconds is not None else "-"
        print(
            f"| {label} | {run.estate.assets} | {run.objects} | {run.generate_seconds:.2f} | {run.seconds:.2f} | "
            f"{1e6 * run.seconds / run.objects:.0f} | {plan} |"
        )
    cache.clear()


def _calls(http, fragment):
    return [c for c in http.calls if fragment in c["url"]]


def _search_pages(assets: int, page: int, trailing: bool) -> int:
    return math.ceil(assets / page) + (1 if trailing and assets % page == 0 else 0)


def _assert_read_exactly_once(run: Run, service_page: int, trailing: bool):
    """Every page was requested once and every hit hydrated once (NFR-04)."""

    estate, http = run.estate, run.http
    searches = _calls(http, "/search/query")
    assert len(searches) == _search_pages(estate.assets, service_page, trailing)
    hydrated = [g for c in _calls(http, "/entity/bulk") for g in c["params"]["guid"]]
    generated = [g for guids in estate.asset_guids.values() for g in guids]
    assert len(hydrated) == len(generated)  # no hit read twice across a boundary
    assert sorted(hydrated) == sorted(generated)  # and none skipped
    assert all(
        len(c["params"]["guid"]) <= BULK_BATCH for c in _calls(http, "/entity/bulk")
    )


def _expected_by_source(estate) -> Dict[str, int]:
    expected: Dict[str, int] = {}
    for name, count in estate.type_counts.items():
        source = ASSET_TYPES[name].source
        expected[source] = expected.get(source, 0) + count
    return expected


# NFR-04 / AC-04.1: inventory --------------------------------------------------------
@pytest.mark.parametrize("label", list(SIZES))
def test_inventory_reads_every_object_once_at_page_boundaries(
    runs, label, record_property
):
    run = runs(label)
    record_property(f"inventory_coverage_seconds_{label}", round(run.seconds, 3))
    print(f"\n{label}: {run.objects} objects, inventory + coverage {run.seconds:.2f}s")

    assert run.snapshot["status"] == contract.SNAPSHOT_COMPLETE
    assert run.snapshot["counts"] == run.estate.expected_objects
    _assert_read_exactly_once(run, SEARCH_PAGE, trailing=label == "1k")
    rows = {
        e["entity"]: e
        for e in run.session.state.records(
            "extractions", snapshot_id=run.snapshot["snapshot_id"]
        )
    }
    # Each paged scope reports the exact rows it read, never a truncated count.
    assert rows["data_map_assets"]["status"] == contract.EXTRACTED
    assert rows["data_map_collections"]["row_count"] == DEFINITIONS["collections"]
    assert rows["glossary_terms"]["row_count"] == DEFINITIONS["uc_terms"]
    assert rows["critical_data_elements"]["row_count"] == DEFINITIONS["cdes"]


# NFR-04 / AC-06.1: coverage -----------------------------------------------------------
@pytest.mark.parametrize("label", list(SIZES))
def test_coverage_gives_every_object_exactly_one_outcome(runs, label):
    run = runs(label)
    coverage, estate = run.coverage, run.estate

    assert coverage["visibility"]["complete"]
    assert coverage["total_objects"] == estate.expected_total
    assert coverage["merged_duplicate_assets"] == estate.merged_duplicate_assets
    assert coverage["by_disposition"] == estate.expected_by_disposition
    assert sum(coverage["by_disposition"].values()) == coverage["total_objects"]
    keys = [row["object_key"] for row in coverage["assets"]]
    assert len(keys) == len(set(keys)) == estate.assets
    assert {
        s["source"]: s["assets"] for s in coverage["by_source"]
    } == _expected_by_source(estate)


def _assert_roughly_linear(seconds: Dict[str, float], objects: Dict[str, int]):
    per_object = {k: max(seconds[k], MIN_SECONDS) / objects[k] for k in seconds}
    labels = list(seconds)
    for smaller, larger in zip(labels, labels[1:]):
        ratio = per_object[larger] / per_object[smaller]
        assert ratio <= LINEAR_SLACK, (
            f"{larger} costs {ratio:.1f}x more per object than {smaller} "
            f"({seconds[smaller]:.2f}s for {objects[smaller]}, "
            f"{seconds[larger]:.2f}s for {objects[larger]})"
        )


def test_inventory_and_coverage_time_grows_roughly_linearly(runs, record_property):
    measured = {label: runs(label) for label in SIZES}
    for label, run in measured.items():
        record_property(
            f"us_per_object_{label}", round(1e6 * run.seconds / run.objects)
        )
    _assert_roughly_linear(
        {k: r.seconds for k, r in measured.items()},
        {k: r.objects for k, r in measured.items()},
    )


# Planning at scale (FR-09, AC-11.1) ---------------------------------------------------------
def _keys_by_category(estate):
    return {
        category: set(estate.keys_of(category))
        for category in {t.category for t in ASSET_TYPES.values()}
    }


@pytest.mark.parametrize("label", ["1k", "10k"])
def test_plan_covers_every_landable_asset_once_and_nothing_else(
    runs, label, record_property
):
    run = runs(label)
    plan = run.plan_once()
    record_property(f"plan_seconds_{label}", round(run.plan_seconds, 3))
    print(
        f"\n{label}: plan {run.plan_seconds:.2f}s, {len(plan['operations'])} operations"
    )
    keys = _keys_by_category(run.estate)

    statuses = {m["source_key"]: m["status"] for m in plan["matches"]}
    assert {statuses[k] for k in keys["fabric"]} == {MATCHED}
    ids = [op["op_id"] for op in plan["operations"]]
    assert len(ids) == len(set(ids))

    def covered(kind):
        found = [
            k
            for op in plan["operations"]
            if op["kind"] == kind
            for k in op["source_keys"]
        ]
        assert len(found) == len(set(found)), f"{kind} lists an asset twice"
        return set(found)

    assert covered("create_mirror") == keys["mirror"]
    assert covered("guided_landing") == keys["guided"]
    # A Hive table is proposed as a shortcut that waits for an approved storage path.
    hive = set(run.estate.keys_of_type("hive_table"))
    assert covered("create_shortcut") == keys["shortcut"] | hive
    planned = {k for op in plan["operations"] for k in op["source_keys"]}
    assert not planned & (keys["gap"] | (keys["no_landing"] - hive))
    assert run.estate.fabric.writes == []  # planning never writes (AC-11.1)


def test_plan_time_grows_roughly_linearly(runs):
    measured = {label: runs(label) for label in ("1k", "10k")}
    _assert_roughly_linear(
        {k: r.plan_cpu() for k, r in measured.items()},
        {k: r.objects for k, r in measured.items()},
    )


# Bounded memory ------------------------------------------------------------------------
def test_peak_memory_per_object_is_bounded_and_does_not_grow(record_property):
    peaks = {}
    for assets in (250, 1_000):
        estate = build_estate(assets, columns_every=10)
        session, _ = make_estate_session(estate)
        session.connect()
        tracemalloc.start()
        try:
            session.inventory()
            objects = session.coverage()["total_objects"]
            session.plan()
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        peaks[assets] = peak / objects
        record_property(f"peak_bytes_per_object_{assets}", round(peaks[assets]))
        print(
            f"\n{assets} assets: peak {peak / 2**20:.1f} MiB, {peaks[assets]:.0f} B/object"
        )
    assert max(peaks.values()) < MAX_PEAK_BYTES_PER_OBJECT
    assert peaks[1_000] <= 2 * peaks[250]


# Page-boundary matrix on small pages ------------------------------------------------------
@pytest.mark.parametrize(
    "assets,service_page,trailing",
    [
        (99, 100, False),
        (100, 100, False),
        (100, 100, True),
        (101, 100, False),
        (200, 100, True),
        # The service returns fewer hits than requested: the token is still followed.
        (301, 30, False),
    ],
)
def test_search_and_bulk_boundaries_are_exact(assets, service_page, trailing):
    estate = build_estate(
        assets,
        page_size=service_page,
        trailing_token=trailing,
        columns_every=3,
        collections=100,
        glossary_terms=100,
        uc_terms=101,
        cdes=100,
    )
    run = _inventory(estate, page_size=100)

    assert run.snapshot["status"] == contract.SNAPSHOT_COMPLETE
    assert run.snapshot["counts"] == estate.expected_objects
    assert run.coverage["total_objects"] == estate.expected_total
    assert run.coverage["by_disposition"] == estate.expected_by_disposition
    _assert_read_exactly_once(run, service_page, trailing)


# Opt-in load tests ---------------------------------------------------------------------------
@pytest.mark.scale
@opt_in
def test_250k_inventory_and_coverage_are_exact_and_linear(runs, record_property):
    large = runs("250k", assets=250_001)
    record_property("inventory_coverage_seconds_250k", round(large.seconds, 3))
    assert large.snapshot["status"] == contract.SNAPSHOT_COMPLETE
    assert large.coverage["total_objects"] == large.estate.expected_total
    assert large.coverage["by_disposition"] == large.estate.expected_by_disposition
    _assert_read_exactly_once(large, SEARCH_PAGE, trailing=False)
    base = runs("50k")
    ratio = (large.seconds / large.objects) / (base.seconds / base.objects)
    assert ratio <= LINEAR_SLACK, f"250k costs {ratio:.1f}x more per object than 50k"


@pytest.mark.scale
@opt_in
def test_50k_plan_covers_every_landable_asset(runs, record_property):
    test_plan_covers_every_landable_asset_once_and_nothing_else(
        runs, "50k", record_property
    )
