import json
import pandas as pd
import re
from datetime import datetime, time, timedelta, timezone
from time import time_ns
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
from sempy_labs.lakehouse._schemas import is_schema_enabled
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


def _format_utc(dt: datetime) -> str:

    return f"{dt.replace(tzinfo=None).isoformat(timespec='milliseconds')}Z"


def _get_daily_windows(start_time: str, end_time: str) -> List[Tuple[str, str]]:
    """Splits a time range into one window per UTC day, as the API does not accept a window spanning multiple days."""

    start_dt = _to_utc(start_time)
    end_dt = _to_utc(end_time)

    if start_dt > end_dt:
        raise ValueError(
            f"{icons.red_dot} The 'start_time' must not be later than the 'end_time'."
        )

    if start_dt.date() == end_dt.date():
        # Values without a time zone are passed to the API as is. An offset must be converted, since the
        # API expects UTC and a '+' in the URL would be decoded as a space.
        return [
            tuple(
                value if dtparser(value).tzinfo is None else _format_utc(_to_utc(value))
                for value in (start_time, end_time)
            )
        ]

    windows = []
    current = start_dt
    # An end time of midnight does not add a window for the day which starts at that moment.
    while current < end_dt:
        next_day = datetime.combine(
            current.date() + timedelta(days=1), time.min, tzinfo=timezone.utc
        )
        window_end = min(end_dt, next_day - timedelta(milliseconds=1))
        windows.append((_format_utc(current), _format_utc(window_end)))
        current = next_day

    if len(windows) > _MAX_DAYS:
        raise ValueError(
            f"{icons.red_dot} The time range spans {len(windows)} UTC days. The maximum is {_MAX_DAYS} days, which is also how long the API retains activity events."
        )

    return windows


def _get_events(
    windows: List[Tuple[str, str]], filter_suffix: str, apply_limits: bool
) -> Tuple[List[dict], int]:
    """
    Retrieves the events of each window. If a limit is reached, only the events of the
    windows which were retrieved completely are returned.

    Returns the events and the number of windows which were retrieved completely.
    """

    events = []
    api_calls = 0

    for index, (window_start, window_end) in enumerate(windows):
        window_events = []
        pages = None
        has_more = True
        url = f"/v1.0/myorg/admin/activityevents?startDateTime='{window_start}'&endDateTime='{window_end}'{filter_suffix}"

        while has_more:
            limit = None
            if apply_limits and api_calls >= _MAX_API_CALLS:
                limit = f"{_MAX_API_CALLS:,} API calls"
            else:
                if pages is None:
                    pages = _base_api(
                        request=url,
                        client="fabric_sp",
                        uses_pagination=True,
                        lazy_pagination=True,
                    )
                page = next(pages)
                api_calls += 1
                has_more = bool(page.get("continuationToken"))
                window_events.extend(page.get("activityEventEntities") or [])
                if apply_limits and len(events) + len(window_events) > _MAX_ROWS:
                    limit = f"{_MAX_ROWS:,} rows"

            if limit and index == 0:
                raise ValueError(
                    f"{icons.red_dot} The limit of {limit} was reached before all events between '{window_start}' and '{window_end}' were retrieved. "
                    "Use a shorter time range (e.g. a few hours) or, if not exporting, a filter."
                )
            if limit:
                print(
                    f"{icons.warning} The limit of {limit} was reached. The results are incomplete: they only contain the events before '{window_start}'. "
                    f"To retrieve the remaining events, run this function again with start_time='{window_start}'."
                )
                return events, index

        events.extend(window_events)

    return events, len(windows)


def _parse_export_table(export_table: str) -> Tuple[Optional[str], str]:
    """Splits 'table', 'schema.table' or 'schema/table' into the schema (if any) and the table name."""

    parts = re.split(r"[./]", export_table)
    if len(parts) > 2 or not all(parts) or re.search(r"\s", export_table):
        raise ValueError(
            f"{icons.red_dot} Invalid 'export_table' value: '{export_table}'. Expected 'table', 'schema.table' or 'schema/table', without spaces."
        )

    return (parts[0], parts[1]) if len(parts) == 2 else (None, parts[0])


def _get_replace_condition(
    df: pd.DataFrame, start_time: datetime, end_time: datetime
) -> str:
    """
    Returns the SQL condition for the rows which the exported events replace: the events within the time range.

    Events outside of the range (e.g. at exactly the end time) are matched by their Id instead, so that they
    do not violate the condition and are not duplicated either.
    """

    created = df["Creation Time"]
    outside = df[~((created >= start_time) & (created < end_time))]
    condition = (
        f"(Creation_Time >= TIMESTAMP '{_format_utc(start_time)}' "
        f"AND Creation_Time < TIMESTAMP '{_format_utc(end_time)}')"
    )
    # The Ids are GUIDs, so they do not need to be escaped.
    outside_ids = outside["Id"].dropna()
    if not outside_ids.empty:
        ids = ", ".join(f"'{i}'" for i in outside_ids)
        condition += f" OR Id IN ({ids})"

    return condition


def _export_events(
    events: List[dict],
    rows: List[dict],
    columns: dict,
    start_time: datetime,
    end_time: datetime,
    schema_name: Optional[str],
    table_name: str,
    lakehouse: Optional[str | UUID],
    workspace: Optional[str | UUID],
):
    """
    Saves the events to a delta table, replacing the events which it already contains for the time range.

    Unlike in the returned dataframe, missing values are saved as nulls.
    """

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

    df["Event Json"] = [json.dumps(e, ensure_ascii=False) for e in events]
    schema["Event_Json"] = icons.data_type_string
    # Based on the time, as obtaining the previous RunId requires reading the history of the table.
    df["RunId"] = time_ns() // 1_000
    df["Timestamp"] = pd.Timestamp.now(tz="UTC")
    schema["RunId"] = icons.data_type_long
    schema["Timestamp"] = icons.data_type_timestamp

    # The API may return the same event more than once.
    df = df[df["Id"].isna() | ~df.duplicated(subset="Id", keep="last")]

    save_as_delta_table(
        dataframe=df.reset_index(drop=True),
        delta_table_name=f"{schema_name}/{table_name}" if schema_name else table_name,
        write_mode="overwrite",
        replace_where=_get_replace_condition(df, start_time, end_time),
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
    If the limit is reached within the first day, an error is raised; in this case use a shorter time range (e.g. a few hours) or, if not exporting, a filter.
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
        If set to 'table', the events are also saved to a delta table in the lakehouse. The table contains one row per event Id with the columns of the dataframe,
        the complete event as json (Event_Json), a RunId and a Timestamp.
        Exporting the same time range again replaces the events of that time range in the table and leaves all other events untouched,
        so recent days may be exported again to add events which arrived late.
        Cannot be combined with activity_filter or user_id_filter, since a filtered export would remove the other events of the time range.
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

    if export == "table" and (
        activity_filter is not None or user_id_filter is not None
    ):
        raise ValueError(
            f"{icons.red_dot} The 'activity_filter' and 'user_id_filter' parameters cannot be combined with export='table', as the export replaces all events of the time range."
        )

    windows = _get_daily_windows(start_time, end_time)

    # Checked before calling the API so that an invalid export target does not waste API calls.
    if export == "table":
        schema_name, table_name = _parse_export_table(export_table)
        has_schema = is_schema_enabled(
            lakehouse=export_lakehouse, workspace=export_workspace
        )
        if schema_name and not has_schema:
            raise ValueError(
                f"{icons.red_dot} The 'export_table' parameter contains a schema but the lakehouse does not have schemas enabled."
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

    events, completed_windows = _get_events(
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
                events=events,
                rows=rows,
                columns=columns,
                start_time=_to_utc(windows[0][0]),
                end_time=_to_utc(windows[completed_windows - 1][1]),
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
