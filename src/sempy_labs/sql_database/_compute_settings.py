from sempy_labs._helper_functions import (
    resolve_item_name_and_id,
    resolve_item_id,
    resolve_workspace_id,
    resolve_workspace_name_and_id,
    _base_api,
    _update_dataframe_datatypes,
)
import pandas as pd
from typing import Optional
from uuid import UUID
from sempy._utils._log import log
import sempy_labs._icons as icons


@log
def get_compute_settings(
    sql_database: str | UUID,
    workspace: Optional[str | UUID] = None,
    return_dataframe: bool = True,
) -> pd.DataFrame | dict:
    """
    Gets the compute settings for the specified SQL database: the current maximum vCore ceiling and the supported maximum vCore targets.

    The maximum vCore value is an upper compute limit, not a guaranteed constant allocation.

    This is a wrapper function for the following API: `Compute Settings - Get Compute Settings <https://learn.microsoft.com/rest/api/fabric/sqldatabase/compute-settings/get-compute-settings>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    sql_database : str | uuid.UUID
        Name or ID of the SQL database.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    return_dataframe : bool, default=True
        If True, returns a pandas dataframe. If False, returns the API response as a dictionary.

    Returns
    -------
    pandas.DataFrame | dict
        A pandas dataframe with the 'Max VCores' and 'Supported Max VCores' columns,
        or a dictionary if return_dataframe is set to False.
    """

    workspace_id = resolve_workspace_id(workspace)
    item_id = resolve_item_id(
        item=sql_database, type="SQLDatabase", workspace=workspace_id
    )

    response = _base_api(
        request=f"/v1/workspaces/{workspace_id}/sqlDatabases/{item_id}/settings/compute",
        client="fabric_sp",
    ).json()

    if not return_dataframe:
        return response

    columns = {
        "Max VCores": "int",
        "Supported Max VCores": "list",
    }
    df = pd.DataFrame(
        [
            {
                "Max VCores": response.get("maxVCores"),
                "Supported Max VCores": response.get("supportedMaxVCores", []),
            }
        ],
        columns=list(columns.keys()),
    )
    _update_dataframe_datatypes(dataframe=df, column_map=columns)

    return df


@log
def resize_compute(
    sql_database: str | UUID,
    max_vcores: int,
    workspace: Optional[str | UUID] = None,
):
    """
    Resizes the compute for the specified SQL database by changing its maximum vCore ceiling.

    The operation runs asynchronously; this function waits for it to complete.

    This is a wrapper function for the following API: `Compute Settings - Resize Compute <https://learn.microsoft.com/rest/api/fabric/sqldatabase/compute-settings/resize-compute>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    sql_database : str | uuid.UUID
        Name or ID of the SQL database.
    max_vcores : int
        The target maximum vCore ceiling. Must be one of the 'Supported Max VCores' values
        returned by :meth:`sempy_labs.sql_database.get_sql_database_compute_settings`.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    """

    if (
        isinstance(max_vcores, bool)
        or not isinstance(max_vcores, int)
        or max_vcores <= 0
    ):
        raise ValueError(
            f"{icons.red_dot} The 'max_vcores' parameter must be a positive integer."
        )

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)
    item_name, item_id = resolve_item_name_and_id(
        item=sql_database, type="SQLDatabase", workspace=workspace_id
    )

    _base_api(
        request=f"/v1/workspaces/{workspace_id}/sqlDatabases/{item_id}/settings/compute/resize",
        method="post",
        payload={"maxVCores": max_vcores},
        status_codes=[200, 202],
        lro_return_status_code=True,
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The compute of the '{item_name}' SQL database within the '{workspace_name}' workspace has been resized to a maximum of {max_vcores} vCores."
    )
