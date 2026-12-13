import pandas as pd
from typing import Optional, List
from uuid import UUID
from sempy._utils._log import log
from sempy_labs._helper_functions import (
    resolve_workspace_id,
    _is_valid_uuid,
    _base_api,
    _create_dataframe,
)


def _build_catalog_filter(
    item_types: Optional[str | List[str]] = None,
    workspaces: Optional[str | UUID | List[str | UUID]] = None,
    filter: Optional[str] = None,
) -> Optional[str]:

    if isinstance(item_types, str):
        item_types = [item_types]
    if isinstance(workspaces, (str, UUID)):
        workspaces = [workspaces]

    conditions = []
    if item_types:
        conditions.append(" or ".join(f"Type eq '{t}'" for t in item_types))
    if workspaces:
        if len(workspaces) > 12:
            raise ValueError(
                "The catalog search filter supports at most 12 workspaces."
            )
        # IDs are used as-is: resolving them calls Get Workspace, which needs a workspace
        # role, while the catalog also returns items shared with only item-level Read access.
        workspace_ids = [
            str(UUID(str(w))) if _is_valid_uuid(w) else resolve_workspace_id(w)
            for w in workspaces
        ]
        conditions.append(" or ".join(f"WorkspaceId eq '{w}'" for w in workspace_ids))
    if filter:
        conditions.append(filter)

    if not conditions:
        return None
    if len(conditions) == 1:
        return conditions[0]
    return " and ".join(f"({c})" for c in conditions)


@log
def search_catalog(
    search: Optional[str] = None,
    item_types: Optional[str | List[str]] = None,
    workspaces: Optional[str | UUID | List[str | UUID]] = None,
    filter: Optional[str] = None,
    page_size: int = 1000,
) -> pd.DataFrame:
    """
    Searches the OneLake catalog for workspaces, items and objects (such as tables) across workspaces.

    Only catalog entries for which the caller has Read (or higher) permissions are returned. This API is currently in preview.

    This is a wrapper function for the following API: `Catalog - Search <https://learn.microsoft.com/rest/api/fabric/core/catalog/search>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    search : str, default=None
        The text to search for across the display name, workspace display name and description of the catalog entries.
        Supports exact phrases ("..."), wildcards (* and ?) and requiring every term (&&).
        Defaults to None which does not filter by text.
    item_types : str | List[str], default=None
        The catalog entry type(s) to return, such as 'Report', 'SemanticModel', 'Lakehouse', 'Workspace' or 'Table'.
        Defaults to None which returns all types.
    workspaces : str | uuid.UUID | List[str | uuid.UUID], default=None
        The Fabric workspace name(s) or ID(s) to search within (at most 12).
        Defaults to None which searches across all workspaces.
    filter : str, default=None
        An additional filter expression in the API's filter syntax (e.g. "Type ne 'Report'").
        It is combined with the item_types and workspaces filters using 'and'.
    page_size : int, default=1000
        The number of entries retrieved per API call. Must be between 1 and 1000.
        All pages are retrieved regardless of this value.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the catalog entries matching the search.
    """

    if not 1 <= page_size <= 1000:
        raise ValueError("The page_size must be between 1 and 1000.")

    columns = {
        "Id": "string",
        "Display Name": "string",
        "Type": "string",
        "Catalog Entry Type": "string",
        "Description": "string",
        "Workspace Id": "string",
        "Workspace Name": "string",
        "Parent Item Id": "string",
        "Parent Item Type": "string",
        "Parent Object Id": "string",
        "Parent Object Name": "string",
        "Parent Object Type": "string",
    }
    df = _create_dataframe(columns=columns)

    payload = {"pageSize": page_size}
    if search:
        payload["search"] = search
    filter_expression = _build_catalog_filter(
        item_types=item_types, workspaces=workspaces, filter=filter
    )
    if filter_expression:
        payload["filter"] = filter_expression

    rows = []
    while True:
        result = _base_api(
            request="/v1/catalog/search",
            method="post",
            payload=payload,
            client="fabric_sp",
        ).json()

        for entry in result.get("value", []):
            hierarchy = entry.get("hierarchy") or {}
            workspace = hierarchy.get("workspace") or {}
            item = hierarchy.get("item") or {}
            obj = hierarchy.get("object") or {}
            rows.append(
                {
                    "Id": entry.get("id"),
                    "Display Name": entry.get("displayName"),
                    "Type": entry.get("type"),
                    "Catalog Entry Type": entry.get("catalogEntryType"),
                    "Description": entry.get("description"),
                    "Workspace Id": workspace.get("id"),
                    "Workspace Name": workspace.get("displayName"),
                    "Parent Item Id": item.get("id"),
                    "Parent Item Type": item.get("type"),
                    "Parent Object Id": obj.get("id"),
                    "Parent Object Name": obj.get("displayName"),
                    "Parent Object Type": obj.get("type"),
                }
            )

        continuation_token = result.get("continuationToken")
        if not continuation_token:
            break
        # The token carries the original search, filter and page size; resending them is rejected.
        payload = {"continuationToken": continuation_token}

    if rows:
        df = pd.DataFrame(rows, columns=list(columns.keys()))

    return df
