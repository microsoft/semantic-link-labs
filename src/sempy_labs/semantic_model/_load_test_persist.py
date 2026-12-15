"""
Delta persistence for DAX load test runs.

Writes six tables under the selected lakehouse:

* ``LoadTests`` – one row per logical test (MERGE on LoadTestId).
* ``LoadTestRuns`` – one row per run (MERGE on RunId).
* ``Queries`` – global query dimension keyed by QueryHash (insert-only so
  FirstSeenAtUtc stays stable).
* ``QueryVisuals`` – (QueryHash, VisualId) from Performance Analyzer imports.
* ``QueryExecutions`` – one row per query attempt, keyed by (Source,
  SourceId); engine metrics are back-filled from the trace.
* ``TraceEvents`` – engine trace events, keyed the same way.
"""

from dataclasses import dataclass
import hashlib
import re
from typing import Iterable, Optional
from uuid import UUID

import pandas as pd

from sempy_labs.semantic_model._load_test_engine import RunResult

SOURCE = "LoadTestRun"


@dataclass
class LakehouseInfo:
    """Destination lakehouse for run history."""

    workspace_id: str
    workspace_name: str
    lakehouse_id: str
    lakehouse_name: str
    abfss: str
    schema: str
    sql_endpoint_id: Optional[str] = None

    @property
    def table_base(self) -> str:
        return f"{self.abfss}/Tables" + (f"/{self.schema}" if self.schema else "")


@dataclass
class WriteSummary:
    """What ``write_run`` wrote."""

    load_test_id: str
    run_id: str
    scenario_hash: str
    queries_written: int
    executions_written: int
    trace_events_written: int
    table_base: str


def resolve_lakehouse(
    lakehouse: str | UUID,
    workspace: Optional[str | UUID] = None,
    schema: Optional[str] = None,
) -> LakehouseInfo:
    """
    Resolves the destination lakehouse. Schema-enabled lakehouses use
    ``schema`` (``dbo`` when it is empty); other lakehouses always use the
    flat ``Tables/`` layout.
    """
    from sempy_labs._helper_functions import (
        _base_api,
        resolve_lakehouse_name_and_id,
        resolve_workspace_name_and_id,
    )

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)
    lakehouse_name, lakehouse_id = resolve_lakehouse_name_and_id(
        lakehouse, workspace_id
    )
    properties = (
        _base_api(
            request=f"/v1/workspaces/{workspace_id}/lakehouses/{lakehouse_id}",
            client="fabric_sp",
        )
        .json()
        .get("properties")
        or {}
    )
    default_schema = properties.get("defaultSchema") or ""
    schema = (schema or "dbo") if default_schema else ""
    return LakehouseInfo(
        workspace_id=str(workspace_id),
        workspace_name=workspace_name,
        lakehouse_id=str(lakehouse_id),
        lakehouse_name=lakehouse_name,
        abfss=f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}",
        schema=schema,
        sql_endpoint_id=(properties.get("sqlEndpointProperties") or {}).get("id"),
    )


def lakehouse_schemas(workspace: str | UUID, lakehouse: str | UUID) -> dict:
    """
    Returns whether a lakehouse uses schemas, its default schema and its
    existing schemas, as ``{"schemaEnabled", "defaultSchema", "schemas"}``.
    """
    from sempy_labs._helper_functions import (
        _base_api,
        resolve_lakehouse_name_and_id,
        resolve_workspace_id,
    )

    workspace_id = resolve_workspace_id(workspace)
    _, lakehouse_id = resolve_lakehouse_name_and_id(lakehouse, workspace_id)
    properties = (
        _base_api(
            request=f"/v1/workspaces/{workspace_id}/lakehouses/{lakehouse_id}",
            client="fabric_sp",
        )
        .json()
        .get("properties")
        or {}
    )
    default_schema = properties.get("defaultSchema") or ""
    if not default_schema:
        return {"schemaEnabled": False, "defaultSchema": "", "schemas": []}
    names = {default_schema}
    try:
        response = _base_api(
            request=f"{workspace_id}/{lakehouse_id}/api/2.1/unity-catalog/schemas"
            f"?catalog_name={lakehouse_id}",
            client="onelake",
        ).json()
        names |= {s["name"] for s in response.get("schemas") or [] if s.get("name")}
    except Exception:
        pass
    return {
        "schemaEnabled": True,
        "defaultSchema": default_schema,
        "schemas": sorted(names, key=str.lower),
    }


def _hash_query(text: str) -> str:
    return hashlib.sha256(text.strip().encode("utf-8")).hexdigest()


_NUMBER = re.compile(r"-?\d+(?:\.\d+)?")
_STRING = re.compile(r"\"[^\"]*\"")
_SPACE = re.compile(r"\s+")


def _shape_hash(text: str) -> str:
    """Hash of the DAX with literals replaced, so filter-value variants match."""
    shape = _NUMBER.sub("?", _STRING.sub('"?"', text))
    shape = _SPACE.sub(" ", shape).strip().lower()
    return hashlib.sha256(shape.encode("utf-8")).hexdigest()


def _slug(text: str) -> str:
    return re.sub(r"[^A-Za-z0-9]+", "-", text or "").strip("-").lower() or "unknown"


def _nstr(value) -> Optional[str]:
    """Never persist empty strings: blank or NaN become NULL."""
    try:
        if value is None or pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    text = str(value).strip()
    return text or None


def _scenario_hash(query_hashes: Iterable[str]) -> str:
    return hashlib.sha256("\u0001".join(query_hashes).encode("utf-8")).hexdigest()


def _int(value) -> Optional[int]:
    return int(value) if pd.notna(value) else None


def write_run(
    spark,
    *,
    table_base: str,
    workspace_id: str,
    workspace_name: str,
    notebook_id: Optional[str],
    notebook_name: Optional[str],
    load_test_name: str,
    target_workspace: str,
    target_dataset: str,
    target_replica: str,
    xmla: str,
    queries,
    query_visuals: Optional[list] = None,
    user_count: int,
    duration_sec: int,
    ramp_sec: int,
    concurrent_queries_per_user: int,
    pause_iter_ms: int,
    pause_query_ms: int,
    skip_results: bool,
    run: RunResult,
    runtime_version: str,
) -> WriteSummary:
    """Writes one run to the six Delta tables under ``table_base``."""
    from concurrent.futures import ThreadPoolExecutor, as_completed
    from delta.tables import DeltaTable
    from pyspark.sql import Row, functions as F
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    if not run.run_id:
        raise RuntimeError("The run has no ID, so it cannot be persisted.")
    run_id = run.run_id
    # Stable across runs of the same test in the same workspace.
    load_test_id = (
        f"lt-{_slug(workspace_name)}-{_slug(notebook_name or load_test_name)}"
    )
    query_hashes = [_hash_query(q) for q in queries]
    scenario_hash = _scenario_hash(query_hashes)
    summary = (run.result_envelope or {}).get("summary") or {}
    duration = summary.get("duration") or {}
    status = (
        "Aborted"
        if run.error_envelope is not None
        else "Cancelled" if run.returncode == 130 else "Completed"
    )
    abort_reason = (run.error_envelope or {}).get("message", "")

    df = pd.read_csv(run.csv_path)
    if len(df):
        started_at = pd.to_datetime(df["StartUtc"].min(), utc=True).to_pydatetime()
        ended_at = pd.to_datetime(df["EndUtc"].max(), utc=True).to_pydatetime()
    else:
        started_at, ended_at = run.started_at, run.ended_at

    def path(name: str) -> str:
        return f"{table_base}/{name}"

    def merge(frame, name: str, keys, update: bool = True):
        # One file per commit keeps small per-run tables compact.
        frame = frame.coalesce(1)
        if DeltaTable.isDeltaTable(spark, path(name)):
            spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
            builder = (
                DeltaTable.forPath(spark, path(name))
                .alias("t")
                .merge(frame.alias("s"), " AND ".join(f"t.{k}=s.{k}" for k in keys))
            )
            if update:
                builder = builder.whenMatchedUpdateAll()
            builder.whenNotMatchedInsertAll().execute()
        else:
            frame.write.format("delta").mode("overwrite").save(path(name))

    def replace_source(frame, name: str):
        # Delete-and-append on (Source, SourceId) keeps re-runs idempotent.
        frame = frame.coalesce(1)
        writer = frame.write.format("delta").option("mergeSchema", "true")
        if DeltaTable.isDeltaTable(spark, path(name)):
            DeltaTable.forPath(spark, path(name)).delete(
                f"Source = '{SOURCE}' AND SourceId = '{run_id}'"
            )
            writer.mode("append").save(path(name))
        else:
            writer.mode("overwrite").save(path(name))

    load_tests_df = spark.createDataFrame(
        [
            Row(
                LoadTestId=load_test_id,
                Name=load_test_name,
                WorkspaceId=workspace_id,
                WorkspaceName=workspace_name,
                NotebookId=str(notebook_id) if notebook_id else None,
                NotebookName=notebook_name or load_test_name,
                TargetWorkspace=target_workspace,
                TargetDataset=target_dataset,
                SourceType="HandAuthored",
                QueryCount=len(queries),
                ScenarioHash=scenario_hash,
                LastRunAtUtc=started_at,
                LastRunId=run_id,
                Status="Active",
            )
        ],
        schema=StructType(
            [
                StructField("LoadTestId", StringType(), False),
                StructField("Name", StringType(), True),
                StructField("WorkspaceId", StringType(), True),
                StructField("WorkspaceName", StringType(), True),
                StructField("NotebookId", StringType(), True),
                StructField("NotebookName", StringType(), True),
                StructField("TargetWorkspace", StringType(), True),
                StructField("TargetDataset", StringType(), True),
                StructField("SourceType", StringType(), True),
                StructField("QueryCount", IntegerType(), True),
                StructField("ScenarioHash", StringType(), True),
                StructField("LastRunAtUtc", TimestampType(), True),
                StructField("LastRunId", StringType(), True),
                StructField("Status", StringType(), True),
            ]
        ),
    )

    # RunName = "<test>-NN", numbered by start time within the test. A rewrite
    # of the same RunId keeps its number.
    run_seq = 1
    if DeltaTable.isDeltaTable(spark, path("LoadTestRuns")):
        run_seq += (
            spark.read.format("delta")
            .load(path("LoadTestRuns"))
            .filter(F.col("LoadTestId") == F.lit(load_test_id))
            .filter(
                (F.col("StartedAtUtc") < F.lit(started_at))
                | (
                    (F.col("StartedAtUtc") == F.lit(started_at))
                    & (F.col("RunId") < F.lit(run_id))
                )
            )
            .count()
        )
    outcomes = df["Outcome"] if len(df) else pd.Series(dtype=str)
    runs_df = spark.createDataFrame(
        [
            Row(
                RunId=run_id,
                LoadTestId=load_test_id,
                RunName=f"{load_test_name}-{run_seq:02d}",
                OwnerType=SOURCE,
                OwnerId=run_id,
                OwnerKey=f"{SOURCE}/{run_id}",
                ScenarioHash=scenario_hash,
                StartedAtUtc=started_at,
                EndedAtUtc=ended_at,
                TargetWorkspace=target_workspace,
                TargetDataset=target_dataset,
                XmlaEndpoint=xmla,
                Replica=_nstr(target_replica),
                UserCount=int(user_count),
                DurationSec=int(duration_sec),
                RampSec=int(ramp_sec),
                ConcurrentQueriesPerUser=int(concurrent_queries_per_user),
                PauseIterMs=int(pause_iter_ms),
                PauseQueryMs=int(pause_query_ms),
                SkipResults=bool(skip_results),
                TotalQueries=int(summary.get("totalExecutions") or len(df)),
                SuccessfulQueries=int(
                    summary.get("successfulExecutions") or (outcomes == "Success").sum()
                ),
                FailedQueries=int(
                    summary.get("failedExecutions") or (outcomes == "Error").sum()
                ),
                Qps=float(summary.get("qps") or 0.0),
                Status=status,
                AbortReason=_nstr(abort_reason),
                P50Ms=float(duration.get("median") or 0.0),
                P95Ms=float(duration.get("p95") or 0.0),
                P99Ms=float(duration.get("p99") or 0.0),
                MeanMs=float(duration.get("mean") or 0.0),
                RuntimeVersion=runtime_version,
            )
        ],
        schema=StructType(
            [
                StructField("RunId", StringType(), False),
                StructField("LoadTestId", StringType(), False),
                StructField("RunName", StringType(), True),
                StructField("OwnerType", StringType(), True),
                StructField("OwnerId", StringType(), True),
                StructField("OwnerKey", StringType(), True),
                StructField("ScenarioHash", StringType(), True),
                StructField("StartedAtUtc", TimestampType(), True),
                StructField("EndedAtUtc", TimestampType(), True),
                StructField("TargetWorkspace", StringType(), True),
                StructField("TargetDataset", StringType(), True),
                StructField("XmlaEndpoint", StringType(), True),
                StructField("Replica", StringType(), True),
                StructField("UserCount", IntegerType(), True),
                StructField("DurationSec", IntegerType(), True),
                StructField("RampSec", IntegerType(), True),
                StructField("ConcurrentQueriesPerUser", IntegerType(), True),
                StructField("PauseIterMs", IntegerType(), True),
                StructField("PauseQueryMs", IntegerType(), True),
                StructField("SkipResults", BooleanType(), True),
                StructField("TotalQueries", IntegerType(), True),
                StructField("SuccessfulQueries", IntegerType(), True),
                StructField("FailedQueries", IntegerType(), True),
                StructField("Qps", DoubleType(), True),
                StructField("Status", StringType(), True),
                StructField("AbortReason", StringType(), True),
                StructField("P50Ms", DoubleType(), True),
                StructField("P95Ms", DoubleType(), True),
                StructField("P99Ms", DoubleType(), True),
                StructField("MeanMs", DoubleType(), True),
                StructField("RuntimeVersion", StringType(), True),
            ]
        ),
    )

    queries_df = (
        spark.createDataFrame(
            [
                Row(
                    QueryHash=query_hashes[i],
                    QueryShapeHash=_shape_hash(q),
                    QueryText=q,
                    FirstSeenAtUtc=started_at,
                )
                for i, q in enumerate(queries)
            ],
            schema=StructType(
                [
                    StructField("QueryHash", StringType(), False),
                    StructField("QueryShapeHash", StringType(), True),
                    StructField("QueryText", StringType(), True),
                    StructField("FirstSeenAtUtc", TimestampType(), True),
                ]
            ),
        ).dropDuplicates(["QueryHash"])
        if len(queries)
        else None
    )

    visual_rows, seen = [], set()
    for i, visual in enumerate(query_visuals or []):
        if not visual or not visual.get("visualId"):
            continue
        key = (query_hashes[i], str(visual["visualId"]))
        if key in seen:
            continue
        seen.add(key)
        visual_rows.append(
            Row(
                QueryHash=key[0],
                VisualId=key[1],
                VisualTitle=str(visual.get("visualTitle") or ""),
                VisualType=str(visual.get("visualType") or ""),
            )
        )
    visuals_df = (
        spark.createDataFrame(
            visual_rows,
            schema=StructType(
                [
                    StructField("QueryHash", StringType(), False),
                    StructField("VisualId", StringType(), False),
                    StructField("VisualTitle", StringType(), True),
                    StructField("VisualType", StringType(), True),
                ]
            ),
        )
        if visual_rows
        else None
    )

    exec_schema = StructType(
        [
            StructField("Source", StringType(), False),
            StructField("SourceId", StringType(), False),
            StructField("LoadTestId", StringType(), True),
            StructField("UserIndex", IntegerType(), True),
            StructField("UserEmail", StringType(), True),
            StructField("QueryIndex", IntegerType(), True),
            StructField("QueryHash", StringType(), True),
            StructField("Iteration", IntegerType(), True),
            StructField("QuerySeq", IntegerType(), True),
            # Back-filled from the ExecutionMetrics trace event.
            StructField("RequestId", StringType(), True),
            # One logical session per virtual user.
            StructField("LogicalSessionId", StringType(), True),
            StructField("StartUtc", TimestampType(), False),
            StructField("EndUtc", TimestampType(), True),
            StructField("StartTimeMs", DoubleType(), True),
            # Pre-bucketed seconds for Power BI axes.
            StructField("StartTimeSec", IntegerType(), True),
            StructField("StartTime10Sec", IntegerType(), True),
            StructField("StartTime30Sec", IntegerType(), True),
            StructField("ClientDurationMs", DoubleType(), True),
            StructField("EngineDurationMs", LongType(), True),
            StructField("EngineCpuMs", LongType(), True),
            StructField("SECpuMs", LongType(), True),
            StructField("FECpuMs", LongType(), True),
            StructField("ExecutionDelayMs", LongType(), True),
            StructField("CapacityThrottlingMs", LongType(), True),
            StructField("PeakMemoryKB", LongType(), True),
            # Raw ExecutionMetrics JSON keeps fields not promoted to columns.
            StructField("ExecutionMetricsJson", StringType(), True),
            # Only populated when a trace includes VertiPaqSEQueryEnd.
            StructField("VertiPaqQueryCount", IntegerType(), True),
            StructField("VertiPaqDurationMs", LongType(), True),
            StructField("DirectQueryCount", IntegerType(), True),
            StructField("DirectQueryDurationMs", LongType(), True),
            StructField("DirectQueryCpuMs", LongType(), True),
            StructField("Outcome", StringType(), False),
            StructField("RowCount", IntegerType(), True),
            StructField("ResponseBytes", LongType(), True),
            StructField("ErrorMessage", StringType(), True),
            StructField("ActiveUsersAtStart", IntegerType(), True),
        ]
    )
    backfilled = [
        "RequestId",
        "EngineDurationMs",
        "EngineCpuMs",
        "SECpuMs",
        "FECpuMs",
        "ExecutionDelayMs",
        "CapacityThrottlingMs",
        "PeakMemoryKB",
        "ExecutionMetricsJson",
        "VertiPaqQueryCount",
        "VertiPaqDurationMs",
        "DirectQueryCount",
        "DirectQueryDurationMs",
        "DirectQueryCpuMs",
    ]
    exec_df = None
    if len(df):
        executions = df.copy()
        executions["StartUtc"] = pd.to_datetime(
            executions["StartUtc"], utc=True, format="ISO8601"
        )
        executions["EndUtc"] = pd.to_datetime(
            executions["EndUtc"], utc=True, format="ISO8601"
        )
        rows = []
        for r in executions.to_dict("records"):
            start_ms = r["StartTimeMs"]
            index = int(r["QueryIndex"])
            rows.append(
                Row(
                    Source=SOURCE,
                    SourceId=str(r["RunId"]),
                    LoadTestId=load_test_id,
                    UserIndex=int(r["UserIndex"]),
                    UserEmail=_nstr(r.get("UserEmail")),
                    QueryIndex=index,
                    QueryHash=(
                        query_hashes[index] if 0 <= index < len(query_hashes) else None
                    ),
                    Iteration=int(r["Iteration"]),
                    QuerySeq=_int(r.get("QuerySeq")),
                    LogicalSessionId=f"{load_test_id}:{int(r['UserIndex'])}",
                    StartUtc=r["StartUtc"].to_pydatetime(),
                    EndUtc=(
                        r["EndUtc"].to_pydatetime() if pd.notna(r["EndUtc"]) else None
                    ),
                    StartTimeMs=float(start_ms) if pd.notna(start_ms) else None,
                    StartTimeSec=int(start_ms // 1000) if pd.notna(start_ms) else None,
                    StartTime10Sec=(
                        int(start_ms // 10000) * 10 if pd.notna(start_ms) else None
                    ),
                    StartTime30Sec=(
                        int(start_ms // 30000) * 30 if pd.notna(start_ms) else None
                    ),
                    ClientDurationMs=(
                        float(r["DurationMs"]) if pd.notna(r["DurationMs"]) else None
                    ),
                    Outcome=str(r["Outcome"]),
                    RowCount=_int(r["RowCount"]),
                    ResponseBytes=_int(r["ResponseBytes"]),
                    ErrorMessage=_nstr(r.get("ErrorMessage")),
                    ActiveUsersAtStart=_int(r["ActiveUsersAtStart"]),
                    **{name: None for name in backfilled},
                )
            )
        exec_df = spark.createDataFrame(rows, schema=exec_schema)

    trace_df = None
    trace_events = 0
    trace = pd.DataFrame()
    if run.trace_csv_path:
        try:
            trace = pd.read_csv(run.trace_csv_path)
        except (FileNotFoundError, pd.errors.EmptyDataError):
            pass
    if len(trace):
        trace["UtcTimestamp"] = pd.to_datetime(
            trace["UtcTimestamp"], utc=True, format="ISO8601"
        )
        trace_rows = [
            Row(
                Source=SOURCE,
                SourceId=run_id,
                LoadTestId=load_test_id,
                UtcTimestamp=r["UtcTimestamp"].to_pydatetime(),
                EventClass=_nstr(r.get("EventClass")),
                DurationMs=_int(r["DurationMs"]),
                CpuMs=_int(r["CpuMs"]),
                ApplicationName=_nstr(r.get("ApplicationName")),
                UserName=_nstr(r.get("UserName")),
                SessionId=_nstr(r.get("SessionId")),
                RequestId=_nstr(r.get("RequestId")),
                ActivityId=_nstr(r.get("ActivityId")),
                DatabaseName=_nstr(r.get("DatabaseName")),
                TextData=_nstr(r.get("TextData")),
            )
            for r in trace.to_dict("records")
        ]
        trace_df = spark.createDataFrame(
            trace_rows,
            schema=StructType(
                [
                    StructField("Source", StringType(), False),
                    StructField("SourceId", StringType(), False),
                    StructField("LoadTestId", StringType(), True),
                    StructField("UtcTimestamp", TimestampType(), False),
                    StructField("EventClass", StringType(), True),
                    StructField("DurationMs", LongType(), True),
                    StructField("CpuMs", LongType(), True),
                    StructField("ApplicationName", StringType(), True),
                    StructField("UserName", StringType(), True),
                    StructField("SessionId", StringType(), True),
                    StructField("RequestId", StringType(), True),
                    StructField("ActivityId", StringType(), True),
                    StructField("DatabaseName", StringType(), True),
                    StructField("TextData", StringType(), True),
                ]
            ),
        )
        trace_events = len(trace_rows)

    if exec_df is not None and trace_df is not None:
        # ExecutionMetrics carries the command's ActivityID; its last 4 bytes
        # are the execution's QuerySeq. Its JSON holds the engine timings.
        metrics_schema = StructType(
            [
                StructField(name, LongType(), True)
                for name in (
                    "vertipaqJobCpuTimeMs",
                    "queryProcessingCpuTimeMs",
                    "totalCpuTimeMs",
                    "durationMs",
                    "executionDelayMs",
                    "capacityThrottlingMs",
                    "approximatePeakMemConsumptionKB",
                    "queryResultRows",
                )
            ]
        )
        metrics = (
            trace_df.where(
                (F.col("EventClass") == F.lit("ExecutionMetrics"))
                & F.col("RequestId").isNotNull()
                & F.col("ActivityId").isNotNull()
                & F.col("TextData").isNotNull()
            )
            .withColumn(
                "QuerySeq",
                F.conv(
                    F.substring(F.regexp_replace(F.col("ActivityId"), "-", ""), 25, 8),
                    16,
                    10,
                ).cast("int"),
            )
            .withColumn("em", F.from_json(F.col("TextData"), metrics_schema))
            .select(
                "SourceId",
                "QuerySeq",
                "RequestId",
                F.col("em.totalCpuTimeMs").alias("EngineCpuMs"),
                F.col("em.durationMs").alias("EngineDurationMs"),
                F.col("em.vertipaqJobCpuTimeMs").alias("SECpuMs"),
                F.col("em.queryProcessingCpuTimeMs").alias("FECpuMs"),
                F.col("em.executionDelayMs").alias("ExecutionDelayMs"),
                F.col("em.capacityThrottlingMs").alias("CapacityThrottlingMs"),
                F.col("em.approximatePeakMemConsumptionKB").alias("PeakMemoryKB"),
                F.col("TextData").alias("ExecutionMetricsJson"),
            )
            .dropDuplicates(["SourceId", "QuerySeq"])
        )
        requests = metrics.select("SourceId", "RequestId", "QuerySeq")

        def per_request(event: str, *aggregates):
            return (
                trace_df.where(
                    (F.col("EventClass") == F.lit(event))
                    & F.col("RequestId").isNotNull()
                )
                .groupBy("SourceId", "RequestId")
                .agg(*aggregates)
                .join(requests, on=["SourceId", "RequestId"], how="inner")
                .drop("RequestId")
            )

        vertipaq = per_request(
            "VertiPaqSEQueryEnd",
            F.count(F.lit(1)).cast("int").alias("VertiPaqQueryCount"),
            F.sum("DurationMs").cast("long").alias("VertiPaqDurationMs"),
        )
        direct_query = per_request(
            "DirectQueryEnd",
            F.count(F.lit(1)).cast("int").alias("DirectQueryCount"),
            F.sum("DurationMs").cast("long").alias("DirectQueryDurationMs"),
            F.sum("CpuMs").cast("long").alias("DirectQueryCpuMs"),
        )
        exec_df = exec_df.drop(*backfilled)
        for side in (metrics, vertipaq, direct_query):
            exec_df = exec_df.join(side, on=["SourceId", "QuerySeq"], how="left")
        exec_df = exec_df.select(*[f.name for f in exec_schema.fields])

    tasks = [
        ("LoadTests", lambda: merge(load_tests_df, "LoadTests", ["LoadTestId"])),
        ("LoadTestRuns", lambda: merge(runs_df, "LoadTestRuns", ["RunId"])),
    ]
    if queries_df is not None:
        tasks.append(
            (
                "Queries",
                lambda: merge(queries_df, "Queries", ["QueryHash"], update=False),
            )
        )
    if visuals_df is not None:
        tasks.append(
            (
                "QueryVisuals",
                lambda: merge(visuals_df, "QueryVisuals", ["QueryHash", "VisualId"]),
            )
        )
    if exec_df is not None:
        tasks.append(
            ("QueryExecutions", lambda: replace_source(exec_df, "QueryExecutions"))
        )
    if trace_df is not None:
        tasks.append(("TraceEvents", lambda: replace_source(trace_df, "TraceEvents")))

    # The writes are independent and dominated by Delta commit overhead, so
    # running them concurrently takes about as long as the slowest one.
    context = spark.sparkContext
    try:
        context.setLocalProperty("spark.scheduler.pool", "fair")
    except Exception:
        pass

    def described(name: str, fn):
        def run_write():
            try:
                context.setJobDescription(f"DAX Load Test: {name} [{run_id[:12]}]")
                return fn()
            finally:
                context.setJobDescription(None)

        return run_write

    errors = []
    with ThreadPoolExecutor(
        max_workers=len(tasks), thread_name_prefix="load-test-delta"
    ) as pool:
        futures = {pool.submit(described(name, fn)): name for name, fn in tasks}
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as exc:
                errors.append(f"{futures[future]}: {type(exc).__name__}: {exc}")
    if errors:
        raise RuntimeError("Delta write failed for: " + "; ".join(errors))

    return WriteSummary(
        load_test_id=load_test_id,
        run_id=run_id,
        scenario_hash=scenario_hash,
        queries_written=len(queries),
        executions_written=0 if exec_df is None else len(df),
        trace_events_written=trace_events,
        table_base=table_base,
    )
