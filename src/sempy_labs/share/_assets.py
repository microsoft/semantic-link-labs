import pandas as pd
from typing import List, Optional
from uuid import UUID
from sempy._utils._log import log
from sempy_labs._helper_functions import (
    _base_api,
    _create_dataframe,
)
from sempy_labs.share._items import _build_share_assets, _resolve_share
import sempy_labs._icons as icons

_asset_columns = {
    "Item Name": "string",
    "Item Type": "string",
    "Item Id": "string",
    "Item Workspace Id": "string",
    "Share As": "string",
    "Added Date Time": "datetime",
}


def _assets_to_dataframe(assets: list) -> pd.DataFrame:

    rows = [
        {
            "Item Name": a.get("displayName"),
            "Item Type": a.get("itemType"),
            "Item Id": (a.get("item") or {}).get("itemId"),
            "Item Workspace Id": (a.get("item") or {}).get("workspaceId"),
            "Share As": a.get("shareAs"),
            "Added Date Time": a.get("addedDateTime"),
        }
        for a in assets
    ]

    if not rows:
        return _create_dataframe(columns=_asset_columns)

    df = pd.DataFrame(rows, columns=list(_asset_columns.keys()))
    df["Added Date Time"] = pd.to_datetime(
        df["Added Date Time"], format="ISO8601", utc=True, errors="coerce"
    )

    return df


@log
def list_share_assets(
    share: str | UUID, workspace: Optional[str | UUID] = None
) -> pd.DataFrame:
    """
    Shows the assets (Fabric items) currently included in the specified share.

    This is a wrapper function for the following API: `Assets - List (beta) <https://learn.microsoft.com/rest/api/fabric/share/assets/list(beta)>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share : str | uuid.UUID
        The name or ID of the share.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the assets of the share.
    """

    _, _, _, share_url = _resolve_share(share, workspace)

    responses = _base_api(
        request=f"{share_url}/assets?beta=True",
        uses_pagination=True,
        client="fabric_sp",
    )

    return _assets_to_dataframe([a for r in responses for a in r.get("value", [])])


@log
def add_share_assets(
    share: str | UUID,
    assets: str | UUID | dict | List[str | UUID | dict],
    workspace: Optional[str | UUID] = None,
) -> pd.DataFrame:
    """
    Adds Fabric items from the share's workspace to the specified share.

    This is a wrapper function for the following API: `Assets - Bulk Add (beta) <https://learn.microsoft.com/rest/api/fabric/share/assets/bulk-add(beta)>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share : str | uuid.UUID
        The name or ID of the share.
    assets : str | uuid.UUID | dict | List[str | uuid.UUID | dict]
        The items to add. They must be in the share's workspace. Each asset can be:

        * An item name or ID (shared as its own item type).
        * A dictionary in the format {"item": name or ID, "type": item type (optional, required if the name is not unique), "shareAs": "Self" or "MirroredOneLake" (optional, defaults to "Self")}.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID of the share.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the added assets.
    """

    if not isinstance(assets, list):
        assets = [assets]

    workspace_name, workspace_id, share_name, share_url = _resolve_share(
        share, workspace
    )
    payload = {"assets": _build_share_assets(assets, workspace_id)}

    result = _base_api(
        request=f"{share_url}/assets/bulkAdd?beta=True",
        method="post",
        payload=payload,
        status_codes=[200, 202],
        lro_return_json=True,
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} {len(payload['assets'])} asset(s) have been added to the '{share_name}' share within the '{workspace_name}' workspace."
    )

    return _assets_to_dataframe((result or {}).get("value", []))


@log
def remove_share_assets(
    share: str | UUID,
    assets: str | UUID | dict | List[str | UUID | dict],
    workspace: Optional[str | UUID] = None,
):
    """
    Removes assets from the specified share. The Fabric items themselves are not deleted.

    This is a wrapper function for the following API: `Assets - Bulk Remove (beta) <https://learn.microsoft.com/rest/api/fabric/share/assets/bulk-remove(beta)>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share : str | uuid.UUID
        The name or ID of the share.
    assets : str | uuid.UUID | dict | List[str | uuid.UUID | dict]
        The assets to remove. Each asset can be an item name or ID, or a dictionary in the format
        {"item": name or ID, "type": item type (optional, required if the name is not unique)}.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID of the share.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    """

    if not isinstance(assets, list):
        assets = [assets]

    workspace_name, workspace_id, share_name, share_url = _resolve_share(
        share, workspace
    )
    # Removal only takes item references; drop shareAs so it isn't validated.
    assets = [
        {k: v for k, v in a.items() if k != "shareAs"} if isinstance(a, dict) else a
        for a in assets
    ]
    items = [a["item"] for a in _build_share_assets(assets, workspace_id)]

    _base_api(
        request=f"{share_url}/assets/bulkRemove?beta=True",
        method="post",
        payload={"items": items},
        status_codes=[200, 202],
        lro_return_status_code=True,
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} {len(items)} asset(s) have been removed from the '{share_name}' share within the '{workspace_name}' workspace."
    )
