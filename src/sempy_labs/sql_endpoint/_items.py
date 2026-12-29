from typing import Optional, Literal
from uuid import UUID
import pandas as pd
from sempy_labs._helper_functions import (
    _base_api,
    _create_dataframe,
    resolve_workspace_name_and_id,
    resolve_item_name_and_id,
    _update_dataframe_datatypes,
    resolve_workspace_id,
    resolve_item_id,
)
import sempy_labs._icons as icons
from sempy._utils._log import log


@log
def list_sql_endpoints(workspace: Optional[str | UUID] = None) -> pd.DataFrame:
    """
    Shows the SQL endpoints within a workspace.

    Parameters
    ----------
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the SQL endpoints within a workspace.
    """

    columns = {
        "SQL Endpoint Id": "string",
        "SQL Endpoint Name": "string",
        "Description": "string",
    }
    df = _create_dataframe(columns=columns)

    workspace_id = resolve_workspace_id(workspace)

    responses = _base_api(
        request=f"/v1/workspaces/{workspace_id}/sqlEndpoints", uses_pagination=True
    )

    rows = []
    for r in responses:
        for v in r.get("value", []):
            rows.append(
                {
                    "SQL Endpoint Id": v.get("id"),
                    "SQL Endpoint Name": v.get("displayName"),
                    "Description": v.get("description"),
                }
            )

    if rows:
        df = pd.DataFrame(rows, columns=list(columns.keys()))

    return df


@log
def refresh_sql_endpoint_metadata(
    item: str | UUID,
    type: Literal["Lakehouse", "MirroredDatabase"],
    workspace: Optional[str | UUID] = None,
    timeout_unit: Literal["Seconds", "Minutes", "Hours", "Days"] = "Minutes",
    timeout_value: int = 15,
    recreate_tables: bool = False,
) -> pd.DataFrame:
    """
    Refreshes the metadata of a SQL endpoint.

    This is a wrapper function for the following API: `Items - Refresh Sql Endpoint Metadata <https://learn.microsoft.com/rest/api/fabric/sqlendpoint/items/refresh-sql-endpoint-metadata>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    item : str | uuid.UUID
        The name or ID of the item (Lakehouse or MirroredDatabase).
    type : typing.Literal['Lakehouse', 'MirroredDatabase']
        The type of the item. Must be 'Lakehouse' or 'MirroredDatabase'.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    timeout_unit : typing.Literal['Seconds', 'Minutes', 'Hours', 'Days'], default='Minutes'
        The unit of time for the request duration before timing out. Additional duration types may be added over time.
    timeout_value : int, default=15
        The number of time units in the request duration.
    recreate_tables : bool, default=False
        When set to true, this property instructs the system to drop and recreate all tables on SQL analytics endpoint during the refresh process. Use this option if you need to fully rebuild tables from their source definitions, for example to resolve inconsistencies or ensure a clean refresh.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the status of the metadata refresh operation.
    """

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)

    item_name, item_id = resolve_item_name_and_id(
        item=item, type=type, workspace=workspace
    )

    if type == "Lakehouse":
        response = _base_api(
            request=f"/v1/workspaces/{workspace_id}/lakehouses/{item_id}",
            client="fabric_sp",
        )
        sql_endpoint_id = (
            response.json()
            .get("properties", {})
            .get("sqlEndpointProperties", {})
            .get("id")
        )
    elif type == "MirroredDatabase":
        response = _base_api(
            request=f"/v1/workspaces/{workspace_id}/mirroredDatabases/{item_id}",
            client="fabric_sp",
        )
        sql_endpoint_id = (
            response.json()
            .get("properties", {})
            .get("sqlEndpointProperties", {})
            .get("id")
        )
    else:
        raise ValueError("Invalid type. Must be 'Lakehouse' or 'MirroredDatabase'.")

    timeout_unit = timeout_unit.capitalize()
    if timeout_unit not in ["Seconds", "Minutes", "Hours", "Days"]:
        raise ValueError(
            "Invalid timeout_unit. Must be 'Seconds', 'Minutes', 'Hours', or 'Days'."
        )
    if timeout_unit == "Hours" and timeout_value > 24:
        raise ValueError("timeout_value cannot exceed 24 when timeout_unit is 'Hours'.")
    if timeout_unit == "Days" and timeout_value > 1:
        raise ValueError("timeout_value cannot exceed 1 when timeout_unit is 'Days'.")
    if timeout_unit == "Minutes" and timeout_value > 1440:
        raise ValueError(
            "timeout_value cannot exceed 1440 when timeout_unit is 'Minutes'."
        )
    if timeout_unit == "Seconds" and timeout_value > 86400:
        raise ValueError(
            "timeout_value cannot exceed 86400 when timeout_unit is 'Seconds'."
        )

    payload = {"timeout": {"timeUnit": timeout_unit, "value": timeout_value}}
    if recreate_tables:
        payload["recreateTables"] = True

    result = _base_api(
        request=f"v1/workspaces/{workspace_id}/sqlEndpoints/{sql_endpoint_id}/refreshMetadata",
        method="post",
        client="fabric_sp",
        status_codes=[200, 202],
        lro_return_json=True,
        payload=payload,
    )

    columns = {
        "Table Name": "string",
        "Status": "string",
        "Start Time": "datetime",
        "End Time": "datetime",
        "Last Successful Sync Time": "datetime",
        "Error Code": "string",
        "Error Message": "string",
    }

    result_value = result.get("value", [])

    if result_value:
        df = pd.json_normalize(result_value)

        # Extract error code and message, set to None if no error
        df["Error Code"] = df.get("error.errorCode", None)
        df["Error Message"] = df.get("error.message", None)

        # Friendly column renaming
        df.rename(
            columns={
                "tableName": "Table Name",
                "startDateTime": "Start Time",
                "endDateTime": "End Time",
                "status": "Status",
                "lastSuccessfulSyncDateTime": "Last Successful Sync Time",
            },
            inplace=True,
        )

        # Drop the original 'error' column if present
        df.drop(columns=[col for col in ["error"] if col in df.columns], inplace=True)

        # Optional: Reorder columns
        column_order = [
            "Table Name",
            "Status",
            "Start Time",
            "End Time",
            "Last Successful Sync Time",
            "Error Code",
            "Error Message",
        ]
        df = df[column_order]

        printout = f"{icons.green_dot} The metadata of the SQL endpoint for the '{item_name}' {type.lower()} within the '{workspace_name}' workspace has been refreshed"
        print(f"{printout} for all tables.")
        _update_dataframe_datatypes(df, columns)
    else:
        # If the target item has no tables to refresh the metadata for
        df = pd.DataFrame(columns=columns.keys())
        print(
            f"{icons.yellow_dot} The SQL endpoint '{item_name}' {type.lower()} within the '{workspace_name}' workspace has no tables to refresh..."
        )

    return df


def _metadata_sync_dataframe(
    item_fields: dict, table_rows: list[dict], columns: dict
) -> pd.DataFrame:
    """
    Builds a dataframe with one row per table, repeating the item-level fields on each row.
    If there are no tables, a single row containing only the item-level fields is returned.
    """

    rows = [{**item_fields, **t} for t in table_rows] or [item_fields]
    df = pd.DataFrame(rows, columns=list(columns.keys()))

    for column, data_type in columns.items():
        if data_type == "datetime":
            # Timestamp precision varies per row, so inferring a single format can produce NaT.
            df[column] = pd.to_datetime(df[column], format="ISO8601", errors="coerce")
        elif data_type == "int":
            df[column] = df[column].astype("Int64")

    return df


def _table_error_fields(table: dict) -> dict:

    error = table.get("error") or {}
    return {
        "Error Code": error.get("errorCode"),
        "Error Message": error.get("message"),
    }


@log
def get_sql_endpoint_metadata_sync_migration_status(
    sql_endpoint: str | UUID,
    workspace: Optional[str | UUID] = None,
) -> pd.DataFrame:
    """
    Gets the metadata sync migration status of the specified SQL analytics endpoint.

    Returns the current synchronization architecture version, the direction of any migration in progress,
    and the results of the most recent completed migration attempt.

    Metadata sync migration is currently in preview.

    This is a wrapper function for the following API: `Items - Get Sql Endpoint Metadata Sync Migration Status <https://learn.microsoft.com/rest/api/fabric/sqlendpoint/items/get-sql-endpoint-metadata-sync-migration-status>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    sql_endpoint : str | uuid.UUID
        The name or ID of the SQL analytics endpoint.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the metadata sync migration status of the SQL analytics endpoint.
        There is one row per table that failed in the most recent completed migration attempt; the
        endpoint-level columns are repeated on each row. If no tables failed, a single row is returned
        with empty table columns.
    """

    workspace_id = resolve_workspace_id(workspace)
    sql_endpoint_id = resolve_item_id(
        item=sql_endpoint, type="SQLEndpoint", workspace=workspace_id
    )

    result = _base_api(
        request=f"/v1/workspaces/{workspace_id}/sqlEndpoints/{sql_endpoint_id}/metadataSyncMigrationStatus",
        client="fabric_sp",
    ).json()

    columns = {
        "Sync Architecture Version": "string",
        "Migration Direction": "string",
        "Last Migration Status": "string",
        "Last Migration Source Version": "string",
        "Last Migration Target Version": "string",
        "Last Migration Completed Time": "datetime",
        "Schema Name": "string",
        "Table Name": "string",
        "Error Code": "string",
        "Error Message": "string",
    }

    last_attempt = result.get("lastMigrationAttempt") or {}
    item_fields = {
        "Sync Architecture Version": result.get("syncArchitectureVersion"),
        "Migration Direction": result.get("itemMigrationDirection"),
        "Last Migration Status": last_attempt.get("itemMigrationStatus"),
        "Last Migration Source Version": last_attempt.get(
            "sourceSyncArchitectureVersion"
        ),
        "Last Migration Target Version": last_attempt.get(
            "targetSyncArchitectureVersion"
        ),
        "Last Migration Completed Time": last_attempt.get("completedDateTime"),
    }
    table_rows = [
        {
            "Schema Name": t.get("schema"),
            "Table Name": t.get("tableName"),
            **_table_error_fields(t),
        }
        for t in result.get("tableFailures") or []
    ]

    return _metadata_sync_dataframe(item_fields, table_rows, columns)


@log
def preflight_sql_endpoint_metadata_sync_upgrade(
    sql_endpoint: str | UUID,
    workspace: Optional[str | UUID] = None,
) -> pd.DataFrame:
    """
    Assesses the specified SQL analytics endpoint for a metadata sync upgrade.

    Runs a readiness assessment without converting any table and returns blocking issues and table eligibility counts.

    Metadata sync migration is currently in preview.

    This is a wrapper function for the following API: `Items - Preflight Sql Endpoint Metadata Sync Upgrade <https://learn.microsoft.com/rest/api/fabric/sqlendpoint/items/preflight-sql-endpoint-metadata-sync-upgrade>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    sql_endpoint : str | uuid.UUID
        The name or ID of the SQL analytics endpoint.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the result of the metadata sync upgrade assessment.
        There is one row per blocked table; the table eligibility counts are repeated on each row.
        If there are no blockers, a single row is returned with empty table columns.
    """

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)
    sql_endpoint_name, sql_endpoint_id = resolve_item_name_and_id(
        item=sql_endpoint, type="SQLEndpoint", workspace=workspace_id
    )

    result = _base_api(
        request=f"/v1/workspaces/{workspace_id}/sqlEndpoints/{sql_endpoint_id}/preflightMetadataSyncUpgrade",
        method="post",
        client="fabric_sp",
        status_codes=[200, 202],
        lro_return_json=True,
    )

    columns = {
        "Evaluated Table Count": "int",
        "Eligible Table Count": "int",
        "Schema Name": "string",
        "Table Name": "string",
        "Corrective Action": "string",
    }

    item_fields = {
        "Evaluated Table Count": result.get("evaluatedTableCount"),
        "Eligible Table Count": result.get("eligibleTableCount"),
    }
    blockers = result.get("blockers") or []
    table_rows = [
        {
            "Schema Name": b.get("schema"),
            "Table Name": b.get("tableName"),
            "Corrective Action": b.get("correctiveAction"),
        }
        for b in blockers
    ]

    printout = f"The metadata sync upgrade assessment of the '{sql_endpoint_name}' SQL analytics endpoint within the '{workspace_name}' workspace"
    if blockers:
        print(
            f"{icons.yellow_dot} {printout} found {len(blockers)} blocking issue(s). {item_fields['Eligible Table Count']} of {item_fields['Evaluated Table Count']} tables are eligible to upgrade."
        )
    else:
        print(
            f"{icons.green_dot} {printout} found no blocking issues. {item_fields['Eligible Table Count']} of {item_fields['Evaluated Table Count']} tables are eligible to upgrade."
        )

    return _metadata_sync_dataframe(item_fields, table_rows, columns)


@log
def upgrade_sql_endpoint_metadata_sync(
    sql_endpoint: str | UUID,
    workspace: Optional[str | UUID] = None,
) -> pd.DataFrame:
    """
    Upgrades metadata sync for the specified SQL analytics endpoint.

    Migrates the endpoint's tables from the v1 regular-table architecture to the v2 external-table architecture.
    Repeated invocations reattempt only tables that have not reached v2.

    Metadata sync migration is currently in preview. Use :func:`preflight_sql_endpoint_metadata_sync_upgrade` to assess
    the SQL analytics endpoint before upgrading.

    This is a wrapper function for the following API: `Items - Upgrade Sql Endpoint Metadata Sync <https://learn.microsoft.com/rest/api/fabric/sqlendpoint/items/upgrade-sql-endpoint-metadata-sync>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    sql_endpoint : str | uuid.UUID
        The name or ID of the SQL analytics endpoint.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the result of the metadata sync upgrade.
        There is one row per table on the endpoint; the endpoint-level columns are repeated on each row.
        If the endpoint has no tables, a single row is returned with empty table columns.
    """

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)
    sql_endpoint_name, sql_endpoint_id = resolve_item_name_and_id(
        item=sql_endpoint, type="SQLEndpoint", workspace=workspace_id
    )

    result = _base_api(
        request=f"/v1/workspaces/{workspace_id}/sqlEndpoints/{sql_endpoint_id}/upgradeMetadataSync",
        method="post",
        client="fabric_sp",
        status_codes=[200, 202],
        lro_return_json=True,
    )

    columns = {
        "Sync Architecture Version": "string",
        "Migration Status": "string",
        "Schema Name": "string",
        "Table Name": "string",
        "Table Sync Architecture Version": "string",
        "Last Successful Sync Time": "datetime",
        "Error Code": "string",
        "Error Message": "string",
    }

    status = result.get("itemMigrationStatus")
    item_fields = {
        "Sync Architecture Version": result.get("syncArchitectureVersion"),
        "Migration Status": status,
    }
    table_rows = [
        {
            "Schema Name": t.get("schema"),
            "Table Name": t.get("tableName"),
            "Table Sync Architecture Version": t.get("syncArchitectureVersion"),
            "Last Successful Sync Time": t.get("lastSuccessfulSyncDateTime"),
            **_table_error_fields(t),
        }
        for t in result.get("tableStatuses") or []
    ]

    dot = {
        "Succeeded": icons.green_dot,
        "PartiallySucceeded": icons.yellow_dot,
        "Failed": icons.red_dot,
    }.get(status, icons.info)
    print(
        f"{dot} The metadata sync upgrade of the '{sql_endpoint_name}' SQL analytics endpoint within the '{workspace_name}' workspace completed with status '{status}'."
    )

    return _metadata_sync_dataframe(item_fields, table_rows, columns)
