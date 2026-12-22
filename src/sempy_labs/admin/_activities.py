import pandas as pd
import re
from datetime import datetime, time, timedelta, timezone
from typing import List, Literal, Optional, Tuple
from uuid import UUID
from dateutil.parser import parse as dtparser
from sempy._utils._log import log
from sempy_labs._helper_functions import (
    _base_api,
    _create_dataframe,
    _update_dataframe_datatypes,
    save_as_delta_table,
)
import sempy_labs._icons as icons

# The API only retains 28 days of events.
_MAX_DAYS = 28
# The API allows 200 requests per hour. Using at most half of them leaves room for other callers.
_MAX_API_CALLS = 100
# Keeps the events within the memory of a small notebook and within what Spark can write from a pandas dataframe.
_MAX_ROWS = 250_000


def _to_utc(value: str) -> datetime:
    """Parses a date/time string. Values without a time zone are considered to be UTC."""

    dt = dtparser(value)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _get_daily_windows(start_time: str, end_time: str) -> List[Tuple[str, str]]:
    """Splits a time range into one window per UTC day, as the API does not accept a window spanning multiple days."""

    start_dt = _to_utc(start_time)
    end_dt = _to_utc(end_time)

    if start_dt > end_dt:
        raise ValueError(
            f"{icons.red_dot} The 'start_time' must not be later than the 'end_time'."
        )

    if start_dt.date() == end_dt.date():
        return [(start_time, end_time)]

    windows = []
    current = start_dt
    # An end time of midnight does not add a window for the day which starts at that moment.
    while current < end_dt:
        next_day = datetime.combine(
            current.date() + timedelta(days=1), time.min, tzinfo=timezone.utc
        )
        window_end = min(end_dt, next_day - timedelta(milliseconds=1))
        windows.append(
            tuple(
                f"{dt.replace(tzinfo=None).isoformat(timespec='milliseconds')}Z"
                for dt in (current, window_end)
            )
        )
        current = next_day

    if len(windows) > _MAX_DAYS:
        raise ValueError(
            f"{icons.red_dot} The time range spans {len(windows)} UTC days. The maximum is {_MAX_DAYS} days, which is also how long the API retains activity events."
        )

    return windows


def _get_events(
    windows: List[Tuple[str, str]], filter_suffix: str, apply_limits: bool
) -> List[dict]:
    """
    Retrieves the events of each window. If a limit is reached, only the events of the
    windows which were retrieved completely are returned.
    """

    events = []
    api_calls = 0

    for index, (window_start, window_end) in enumerate(windows):
        window_events = []
        url = f"/v1.0/myorg/admin/activityevents?startDateTime='{window_start}'&endDateTime='{window_end}'{filter_suffix}"

        while url:
            limit = None
            if apply_limits and api_calls >= _MAX_API_CALLS:
                limit = f"{_MAX_API_CALLS:,} API calls"
            else:
                response = _base_api(request=url, client="fabric_sp").json()
                api_calls += 1
                window_events.extend(response.get("activityEventEntities") or [])
                if apply_limits and len(events) + len(window_events) > _MAX_ROWS:
                    limit = f"{_MAX_ROWS:,} rows"

            if limit and index == 0:
                raise ValueError(
                    f"{icons.red_dot} The limit of {limit} was reached before all events between '{window_start}' and '{window_end}' were retrieved. "
                    "Use a shorter time range (e.g. a few hours) or a filter."
                )
            if limit:
                print(
                    f"{icons.warning} The limit of {limit} was reached. The results are incomplete: they only contain the events before '{window_start}'. "
                    f"To retrieve the remaining events, run this function again with start_time='{window_start}'."
                )
                return events

            url = (
                response.get("continuationUri")
                if response.get("continuationToken")
                else None
            )

        events.extend(window_events)

    return events


def _parse_export_table(export_table: str) -> Tuple[Optional[str], str]:
    """Splits 'table', 'schema.table' or 'schema/table' into the schema (if any) and the table name."""

    parts = re.split(r"[./]", export_table)
    if len(parts) > 2 or not all(parts) or re.search(r"\s", export_table):
        raise ValueError(
            f"{icons.red_dot} Invalid 'export_table' value: '{export_table}'. Expected 'table', 'schema.table' or 'schema/table', without spaces."
        )

    return (parts[0], parts[1]) if len(parts) == 2 else (None, parts[0])


def _export_events(
    rows: List[dict],
    columns: dict,
    run_id: int,
    schema_name: Optional[str],
    table_name: str,
    lakehouse: Optional[str | UUID],
    workspace: Optional[str | UUID],
):
    """Appends the events to a delta table. Unlike in the returned dataframe, missing values are saved as nulls."""

    # The object data type prevents integers from becoming floats in columns with missing values.
    df = pd.DataFrame(rows, columns=list(columns.keys()), dtype=object)
    schema = {}
    for column, data_type in columns.items():
        if data_type == "string":
            df[column] = df[column].map(lambda v: None if v is None else str(v))
        elif data_type == "datetime":
            df[column] = pd.to_datetime(df[column], utc=True)
            data_type = icons.data_type_timestamp
        schema[column.replace(" ", "_")] = data_type

    df["RunId"] = run_id
    df["Timestamp"] = pd.Timestamp.now(tz="UTC")
    schema["RunId"] = icons.data_type_long
    schema["Timestamp"] = icons.data_type_timestamp

    save_as_delta_table(
        dataframe=df,
        delta_table_name=f"{schema_name}/{table_name}" if schema_name else table_name,
        write_mode="append",
        schema=schema,
        merge_schema=True,
        lakehouse=lakehouse,
        workspace=workspace,
    )


@log
def list_activity_events(
    start_time: str,
    end_time: str,
    activity_filter: Optional[str] = None,
    user_id_filter: Optional[str] = None,
    return_dataframe: bool = True,
    export: Optional[Literal["table"]] = None,
    export_table: str = "activityevents",
    export_lakehouse: Optional[str | UUID] = None,
    export_workspace: Optional[str | UUID] = None,
) -> pd.DataFrame | dict:
    """
    Shows a list of audit activity events for a tenant.

    This is a wrapper function for the following API: `Admin - Get Activity Events <https://learn.microsoft.com/rest/api/power-bi/admin/get-activity-events>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    The API only accepts time windows within a single UTC day. If the time range spans multiple days, this function calls the API for each day and combines the results.

    The following limits apply if the time range spans multiple UTC days or if the results are exported:

    * **28 days** per run. This is also how long the API retains activity events. A longer time range raises an error before any API call is made.
    * **100 API calls** per run. The API allows 200 requests per hour and each day requires at least one request (more if the day has many events),
      so this leaves half of the hourly allowance for other callers.
    * **250,000 rows** per run. This avoids running out of memory in the notebook and keeps the export at a size which Spark can write.

    If the API call or row limit is reached, only the days which were retrieved completely are returned (and exported),
    and a warning shows the start_time to use for retrieving the remaining events.
    If the limit is reached within the first day, an error is raised; in this case use a shorter time range (e.g. a few hours) or a filter.
    Wait before running the function again if the hourly request allowance may be exhausted.

    Parameters
    ----------
    start_time : str
        Start date and time of the window for audit event results. Example: "2024-09-25T07:55:00".
        Times are in UTC unless a time zone is specified.
    end_time : str
        End date and time of the window for audit event results. Example: "2024-09-25T08:55:00".
        May be on a later day than the start_time. A date without a time refers to the start of that day, so the events of that day are not included.
    activity_filter : str, default=None
        Filter value for activities. Example: 'viewreport'.
    user_id_filter : str, default=None
        Email address of the user.
    return_dataframe : bool, default=True
        If True the response is a pandas.DataFrame. If False returns the original Json. Default True
    export : typing.Literal['table'], default=None
        If set to 'table', the events are also appended to a delta table in the lakehouse, along with a RunId and a Timestamp column.
        Exporting the same time range more than once results in duplicate events in the table.
    export_table : str, default="activityevents"
        The name of the delta table to which the events are exported if export is set to 'table'.
        A schema may be specified if the lakehouse has schemas enabled, as either 'schema.table' or 'schema/table'. If no schema is specified for such a lakehouse, the 'dbo' schema is used.
    export_lakehouse : str | uuid.UUID, default=None
        The Fabric lakehouse name or ID to which the events are exported if export is set to 'table'.
        Defaults to None which resolves to the lakehouse attached to the notebook.
    export_workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID used by the lakehouse to which the events are exported if export is set to 'table'.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame | dict
        A pandas dataframe or json showing a list of audit activity events for a tenant.
    """
    if export is not None:
        export = export.lower()
    if export not in (None, "table"):
        raise ValueError(
            f"{icons.red_dot} Invalid value for 'export'. Expected None or 'table'."
        )

    windows = _get_daily_windows(start_time, end_time)

    # Resolved before calling the API so that an invalid export target does not waste API calls.
    if export == "table":
        from sempy_labs.semantic_model._vertipaq_analyzer import get_run_id

        schema_name, table_name = _parse_export_table(export_table)
        run_id = get_run_id(
            lakehouse=export_lakehouse,
            schema=schema_name,
            workspace=export_workspace,
            save_table_name=table_name,
        )

    columns = {
        "Id": "string",
        "Record Type": "string",
        "Creation Time": "datetime",
        "Operation": "string",
        "Organization Id": "string",
        "User Type": "string",
        "User Key": "string",
        "Workload": "string",
        "Result Status": "string",
        "User Id": "string",
        "Client IP": "string",
        "User Agent": "string",
        "Activity": "string",
        "Workspace Name": "string",
        "Workspace Id": "string",
        "Workspaces Semicolon Delimited List": "string",
        "Object Id": "string",
        "Request Id": "string",
        "Object Type": "string",
        "Object Display Name": "string",
        "Experience": "string",
        "Refresh Enforcement Policy": "string",
        "Is Success": "bool",
        "Activity Id": "string",
        "Item Name": "string",
        "Dataset Name": "string",
        "Report Name": "string",
        "Capacity Id": "string",
        "Capacity Name": "string",
        "App Name": "string",
        "Dataset Id": "string",
        "Report Id": "string",
        "Artifact Id": "string",
        "Artifact Name": "string",
        "Report Type": "string",
        "App Report Id": "string",
        "Distribution Method": "string",
        "Consumption Method": "string",
        "Artifact Kind": "string",
    }
    df = _create_dataframe(columns=columns)

    conditions = []
    if activity_filter is not None:
        conditions.append(f"Activity eq '{activity_filter}'")
    if user_id_filter is not None:
        conditions.append(f"UserId eq '{user_id_filter}'")

    filter_suffix = f"&$filter={' and '.join(conditions)}" if conditions else ""

    events = _get_events(
        windows=windows,
        filter_suffix=filter_suffix,
        apply_limits=len(windows) > 1 or export == "table",
    )

    rows = []
    if return_dataframe or export == "table":
        for i in events:
            rows.append(
                {
                    "Id": i.get("Id"),
                    "Record Type": i.get("RecordType"),
                    "Creation Time": i.get("CreationTime"),
                    "Operation": i.get("Operation"),
                    "Organization Id": i.get("OrganizationId"),
                    "User Type": i.get("UserType"),
                    "User Key": i.get("UserKey"),
                    "Workload": i.get("Workload"),
                    "Result Status": i.get("ResultStatus"),
                    "User Id": i.get("UserId"),
                    "Client IP": i.get("ClientIP"),
                    "User Agent": i.get("UserAgent"),
                    "Activity": i.get("Activity"),
                    "Workspace Name": i.get("WorkSpaceName"),
                    "Workspace Id": i.get("WorkspaceId"),
                    "Workspaces Semicolon Delimited List": i.get(
                        "WorkspacesSemicolonDelimitedList"
                    ),
                    "Object Id": i.get("ObjectId"),
                    "Request Id": i.get("RequestId"),
                    "Object Type": i.get("ObjectType"),
                    "Object Display Name": i.get("ObjectDisplayName"),
                    "Experience": i.get("Experience"),
                    "Refresh Enforcement Policy": i.get("RefreshEnforcementPolicy"),
                    "Is Success": i.get("IsSuccess"),
                    "Activity Id": i.get("ActivityId"),
                    "Item Name": i.get("ItemName"),
                    "Dataset Name": i.get("DatasetName"),
                    "Report Name": i.get("ReportName"),
                    "Capacity Id": i.get("CapacityId"),
                    "Capacity Name": i.get("CapacityName"),
                    "App Name": i.get("AppName"),
                    "Dataset Id": i.get("DatasetId"),
                    "Report Id": i.get("ReportId"),
                    "Artifact Id": i.get("ArtifactId"),
                    "Artifact Name": i.get("ArtifactName"),
                    "Report Type": i.get("ReportType"),
                    "App Report Id": i.get("AppReportId"),
                    "Distribution Method": i.get("DistributionMethod"),
                    "Consumption Method": i.get("ConsumptionMethod"),
                    "Artifact Kind": i.get("ArtifactKind"),
                }
            )

    if export == "table":
        if rows:
            _export_events(
                rows=rows,
                columns=columns,
                run_id=run_id,
                schema_name=schema_name,
                table_name=table_name,
                lakehouse=export_lakehouse,
                workspace=export_workspace,
            )
        else:
            print(
                f"{icons.info} There are no activity events to export for the specified time range."
            )

    if return_dataframe:
        if rows:
            df = pd.DataFrame(rows, columns=list(columns.keys()))
            _update_dataframe_datatypes(dataframe=df, column_map=columns)
        return df
    else:
        return {"activityEventEntities": events}
