from typing import Optional, List, Dict
from urllib.parse import quote
from uuid import UUID
from sempy._utils._log import log
from sempy_labs._helper_functions import (
    resolve_workspace_id,
    resolve_item_id,
    resolve_lakehouse_id,
    _is_valid_uuid,
    _base_api,
)
import sempy_labs._icons as icons


def _table_metadata_request(
    table: str,
    schema: str,
    item: Optional[str | UUID],
    type: str,
    workspace: Optional[str | UUID],
) -> str:

    # IDs are used as-is: resolving them calls the workspace APIs, which need a workspace
    # role, while a shared lakehouse can be read with only item-level OneLake access.
    if _is_valid_uuid(workspace):
        workspace_id = str(UUID(str(workspace)))
    else:
        workspace_id = resolve_workspace_id(workspace)

    if item is None:
        if type != "Lakehouse":
            raise ValueError(
                f"{icons.red_dot} The 'item' parameter is required when the 'type' parameter is not 'Lakehouse'."
            )
        item_id = resolve_lakehouse_id(lakehouse=None, workspace=workspace_id)
    elif _is_valid_uuid(item):
        item_id = str(UUID(str(item)))
    else:
        item_id = resolve_item_id(item=item, type=type, workspace=workspace_id)

    return (
        f"{workspace_id}/{item_id}/schemas/{quote(schema, safe='')}"
        f"/tables/{quote(table, safe='')}/additionalMetadata"
    )


@log
def get_table_metadata(
    table: str,
    schema: str = "dbo",
    item: Optional[str | UUID] = None,
    type: str = "Lakehouse",
    workspace: Optional[str | UUID] = None,
) -> dict:
    """
    Gets the additional metadata (descriptions and tags) of a OneLake table and its columns.

    This is a wrapper function for the following API: `Read and write additional table metadata (preview) <https://learn.microsoft.com/fabric/onelake/table-apis/additional-table-metadata>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    table : str
        The name of the table. For an internal OneLake table shortcut, the metadata of the target table is returned.
    schema : str, default="dbo"
        The name of the schema in which the table resides.
    item : str | uuid.UUID, default=None
        The name or ID of the Fabric item (i.e. lakehouse) which contains the table.
        Defaults to None which resolves to the lakehouse attached to the notebook.
    type : str, default="Lakehouse"
        The `item type <https://learn.microsoft.com/rest/api/fabric/core/items/list-items?tabs=HTTP#itemtype>`_ of the item.
        Required to resolve the item if it is specified by name.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    dict
        The additional metadata of the table, which may contain the table ``description``, the table ``tags``
        and a ``columns`` list whose entries contain the ``columnName``, ``description`` and ``tags`` of a column.
    """

    request = _table_metadata_request(
        table=table, schema=schema, item=item, type=type, workspace=workspace
    )

    return _base_api(request=request, client="onelake_common").json()


@log
def set_table_metadata(
    table: str,
    description: Optional[str] = None,
    tags: Optional[Dict[str, str]] = None,
    columns: Optional[List[dict]] = None,
    schema: str = "dbo",
    item: Optional[str | UUID] = None,
    type: str = "Lakehouse",
    workspace: Optional[str | UUID] = None,
) -> dict:
    """
    Sets the additional metadata (descriptions and tags) of a OneLake table and its columns.

    This replaces all of the table's existing additional metadata; it is not a partial update. Any description,
    tag or column metadata which is not specified is removed. To keep existing metadata, retrieve it with
    :func:`get_table_metadata`, modify it and pass all of it to this function.

    This is a wrapper function for the following API: `Read and write additional table metadata (preview) <https://learn.microsoft.com/fabric/onelake/table-apis/additional-table-metadata>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    table : str
        The name of the table. For an internal OneLake table shortcut, the metadata of the target table is set.
    description : str, default=None
        The table description (maximum 1,024 characters).
    tags : Dict[str, str], default=None
        The table tags as key-value pairs (keys have a maximum of 128 characters, values a maximum of 256 characters).
        Example: {"domain": "sales", "owner": "sales-analytics"}
    columns : List[dict], default=None
        The descriptions and tags of existing columns in the table. Each entry must contain the ``columnName`` and may
        contain a ``description`` (maximum 1,024 characters) and ``tags`` (same limits as the table tags).
        Example: [{"columnName": "customer_id", "description": "Customer identifier.", "tags": {"role": "customer-key"}}]
    schema : str, default="dbo"
        The name of the schema in which the table resides.
    item : str | uuid.UUID, default=None
        The name or ID of the Fabric item (i.e. lakehouse) which contains the table.
        Defaults to None which resolves to the lakehouse attached to the notebook.
    type : str, default="Lakehouse"
        The `item type <https://learn.microsoft.com/rest/api/fabric/core/items/list-items?tabs=HTTP#itemtype>`_ of the item.
        Required to resolve the item if it is specified by name.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    dict
        The additional metadata of the table after the update.
    """

    payload = {}
    if description is not None:
        payload["description"] = description
    if tags is not None:
        if not isinstance(tags, dict):
            raise ValueError(
                f"{icons.red_dot} The 'tags' parameter must be a dictionary."
            )
        payload["tags"] = tags
    if columns is not None:
        if isinstance(columns, dict):
            columns = [columns]
        for c in columns:
            if not isinstance(c, dict) or not c.get("columnName"):
                raise ValueError(
                    f"{icons.red_dot} Each entry in the 'columns' parameter must be a dictionary containing a 'columnName'."
                )
        payload["columns"] = columns

    request = _table_metadata_request(
        table=table, schema=schema, item=item, type=type, workspace=workspace
    )

    response = _base_api(
        request=request,
        client="onelake_common",
        method="post",
        payload=payload,
    ).json()

    print(
        f"{icons.green_dot} The additional metadata of the '{schema}.{table}' table has been set."
    )

    return response
