import pandas as pd
from os import PathLike
from typing import Optional, Tuple
from uuid import UUID
import sempy.fabric as fabric
from sempy._utils._log import log
from sempy_labs._helper_functions import (
    resolve_workspace_id,
    resolve_workspace_name_and_id,
    resolve_item_id,
    resolve_item_name_and_id,
    create_folder_if_not_exists,
    _base_api,
    _build_url,
    _create_dataframe,
    _is_valid_uuid,
)
import sempy_labs._icons as icons

_share_subscription_columns = {
    "Share Subscription Name": "string",
    "Share Subscription Id": "string",
    "Description": "string",
    "Folder Id": "string",
    "Status": "string",
    "Share Version": "string",
    "Producer Tenant Id": "string",
    "Producer Tenant Name": "string",
    "Producer Verified Domain Name": "string",
}


def _share_subscription_to_row(v: dict) -> dict:

    properties = v.get("properties") or {}
    producer = properties.get("producerTenantDetails") or {}
    return {
        "Share Subscription Name": v.get("displayName"),
        "Share Subscription Id": v.get("id"),
        "Description": v.get("description"),
        "Folder Id": v.get("folderId"),
        "Status": properties.get("status"),
        "Share Version": properties.get("shareVersion"),
        "Producer Tenant Id": producer.get("tenantId"),
        "Producer Tenant Name": producer.get("displayName"),
        "Producer Verified Domain Name": producer.get("verifiedDomainName"),
    }


def _resolve_share_subscription(
    share_subscription: str | UUID, workspace: Optional[str | UUID]
) -> Tuple[str, str, str]:
    """
    Returns the workspace name, the Share Subscription name and the base URL of the Share Subscription.
    """

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)
    item_name, item_id = resolve_item_name_and_id(
        item=share_subscription, type="ShareSubscription", workspace=workspace_id
    )

    return (
        workspace_name,
        item_name,
        f"/v1/workspaces/{workspace_id}/shareSubscriptions/{item_id}",
    )


def _validate_description(description: Optional[str]):

    if description is not None and len(description) > 256:
        raise ValueError(
            f"{icons.red_dot} The 'description' parameter cannot exceed 256 characters."
        )


@log
def list_share_subscriptions(
    workspace: Optional[str | UUID] = None,
    recursive: bool = True,
    root_folder: Optional[str | PathLike | UUID] = None,
) -> pd.DataFrame:
    """
    Shows the Share Subscriptions within a workspace.

    This is a wrapper function for the following API: `Items - List Share Subscriptions <https://learn.microsoft.com/rest/api/fabric/sharesubscription/items/list-share-subscriptions>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    recursive : bool, default=True
        If True, lists the Share Subscriptions in the root folder and all of its nested folders.
        If False, lists only the Share Subscriptions directly within the root folder.
    root_folder : str | os.PathLike | uuid.UUID, default=None
        The folder path or ID used as the root folder for listing Share Subscriptions.
        Defaults to None which uses the workspace as the root folder.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the Share Subscriptions within a workspace.
    """

    workspace_id = resolve_workspace_id(workspace)

    params = {"recursive": str(recursive).lower()}
    if root_folder is not None:
        params["rootFolderId"] = (
            str(root_folder)
            if _is_valid_uuid(str(root_folder))
            else fabric.resolve_folder_id(folder=root_folder, workspace=workspace_id)
        )

    responses = _base_api(
        request=_build_url(f"/v1/workspaces/{workspace_id}/shareSubscriptions", params),
        uses_pagination=True,
        client="fabric_sp",
    )

    rows = [
        _share_subscription_to_row(v) for r in responses for v in r.get("value", [])
    ]

    if not rows:
        return _create_dataframe(columns=_share_subscription_columns)

    return pd.DataFrame(rows, columns=list(_share_subscription_columns.keys()))


@log
def get_share_subscription(
    share_subscription: str | UUID, workspace: Optional[str | UUID] = None
) -> pd.DataFrame:
    """
    Shows the properties of the specified Share Subscription, including its status and producer tenant.

    This is a wrapper function for the following API: `Items - Get Share Subscription <https://learn.microsoft.com/rest/api/fabric/sharesubscription/items/get-share-subscription>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share_subscription : str | uuid.UUID
        The name or ID of the Share Subscription.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the properties of the specified Share Subscription.
    """

    workspace_id = resolve_workspace_id(workspace)
    item_id = resolve_item_id(
        item=share_subscription, type="ShareSubscription", workspace=workspace_id
    )

    result = _base_api(
        request=f"/v1/workspaces/{workspace_id}/shareSubscriptions/{item_id}",
        client="fabric_sp",
    ).json()

    return pd.DataFrame(
        [_share_subscription_to_row(result)],
        columns=list(_share_subscription_columns.keys()),
    )


@log
def create_share_subscription(
    name: str,
    invitation_url: str,
    description: Optional[str] = None,
    folder: Optional[str | PathLike] = None,
    workspace: Optional[str | UUID] = None,
):
    """
    Creates a Share Subscription from a producer's share invitation.

    The Share Subscription's content is provisioned into the workspace by :func:`synchronize_share_subscription`.

    This is a wrapper function for the following API: `Items - Create Share Subscription <https://learn.microsoft.com/rest/api/fabric/sharesubscription/items/create-share-subscription>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    name : str
        The name of the Share Subscription.
    invitation_url : str
        The invitation URL of the producer's share (i.e. 'https://app.fabric.microsoft.com/share/invite/...').
        An invitation can only be used to create one Share Subscription.
    description : str, default=None
        A description of the Share Subscription. Maximum length is 256 characters.
    folder : str | os.PathLike, default=None
        The folder within the workspace where the Share Subscription will be created.
        Defaults to None which places the Share Subscription in the root of the workspace.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    """

    _validate_description(description)
    if not invitation_url or not invitation_url.strip():
        raise ValueError(
            f"{icons.red_dot} The 'invitation_url' parameter must be the share's invitation URL."
        )

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)

    payload = {
        "displayName": name,
        "creationPayload": {"invitationUrl": invitation_url.strip()},
    }
    if description:
        payload["description"] = description
    if folder:
        payload["folderId"] = create_folder_if_not_exists(
            folder=folder, workspace=workspace_id
        )

    _base_api(
        request=f"/v1/workspaces/{workspace_id}/shareSubscriptions",
        method="post",
        payload=payload,
        status_codes=[201, 202],
        lro_return_status_code=True,
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The '{name}' Share Subscription has been created within the '{workspace_name}' workspace."
    )


@log
def update_share_subscription(
    share_subscription: str | UUID,
    name: Optional[str] = None,
    description: Optional[str] = None,
    workspace: Optional[str | UUID] = None,
):
    """
    Updates the name and/or description of a Share Subscription.

    This is a wrapper function for the following API: `Items - Update Share Subscription <https://learn.microsoft.com/rest/api/fabric/sharesubscription/items/update-share-subscription>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share_subscription : str | uuid.UUID
        The name or ID of the Share Subscription.
    name : str, default=None
        The new name of the Share Subscription.
        Defaults to None which keeps the existing name.
    description : str, default=None
        The new description of the Share Subscription. Maximum length is 256 characters.
        Defaults to None which keeps the existing description.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    """

    if name is None and description is None:
        raise ValueError(
            f"{icons.red_dot} At least one of the 'name' or 'description' parameters must be provided."
        )
    _validate_description(description)

    workspace_name, item_name, url = _resolve_share_subscription(
        share_subscription, workspace
    )

    payload = {}
    if name is not None:
        payload["displayName"] = name
    if description is not None:
        payload["description"] = description

    _base_api(request=url, method="patch", payload=payload, client="fabric_sp")

    print(
        f"{icons.green_dot} The '{item_name}' Share Subscription within the '{workspace_name}' workspace has been updated."
    )


@log
def delete_share_subscription(
    share_subscription: str | UUID, workspace: Optional[str | UUID] = None
):
    """
    Deletes a Share Subscription.

    This is a wrapper function for the following API: `Items - Delete Share Subscription <https://learn.microsoft.com/rest/api/fabric/sharesubscription/items/delete-share-subscription>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share_subscription : str | uuid.UUID
        The name or ID of the Share Subscription.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    """

    workspace_name, item_name, url = _resolve_share_subscription(
        share_subscription, workspace
    )

    _base_api(request=url, method="delete", client="fabric_sp")

    print(
        f"{icons.green_dot} The '{item_name}' Share Subscription has been deleted from the '{workspace_name}' workspace."
    )


@log
def synchronize_share_subscription(
    share_subscription: str | UUID, workspace: Optional[str | UUID] = None
):
    """
    Synchronizes a Share Subscription: provisions the producer's shared content into the workspace as Fabric items
    and updates it to the producer's current published version. On success, the Share Subscription becomes active.

    Running it again is safe and picks up added or removed content and refreshed policies.

    This is a wrapper function for the following API: `Items - Synchronize (beta) <https://learn.microsoft.com/rest/api/fabric/sharesubscription/items/synchronize(beta)>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share_subscription : str | uuid.UUID
        The name or ID of the Share Subscription.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    """

    workspace_name, item_name, url = _resolve_share_subscription(
        share_subscription, workspace
    )

    _base_api(
        request=f"{url}/synchronize?beta=True",
        method="post",
        status_codes=[200, 202],
        lro_return_status_code=True,
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The '{item_name}' Share Subscription within the '{workspace_name}' workspace has been synchronized."
    )


@log
def list_share_subscription_assets(
    share_subscription: str | UUID, workspace: Optional[str | UUID] = None
) -> pd.DataFrame:
    """
    Shows the Fabric items provisioned in the workspace for the specified Share Subscription.
    The list is empty until the Share Subscription has been synchronized.

    This is a wrapper function for the following API: `Items - List Assets (beta) <https://learn.microsoft.com/rest/api/fabric/sharesubscription/items/list-assets(beta)>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share_subscription : str | uuid.UUID
        The name or ID of the Share Subscription.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the provisioned assets of the Share Subscription.
    """

    columns = {
        "Item Name": "string",
        "Item Type": "string",
        "Item Id": "string",
        "Item Workspace Id": "string",
        "Added Date Time": "datetime",
    }

    _, _, url = _resolve_share_subscription(share_subscription, workspace)

    responses = _base_api(
        request=f"{url}/assets?beta=True", uses_pagination=True, client="fabric_sp"
    )

    rows = [
        {
            "Item Name": a.get("displayName"),
            "Item Type": a.get("itemType"),
            "Item Id": (a.get("item") or {}).get("itemId"),
            "Item Workspace Id": (a.get("item") or {}).get("workspaceId"),
            "Added Date Time": a.get("addedDateTime"),
        }
        for r in responses
        for a in r.get("value", [])
    ]

    if not rows:
        return _create_dataframe(columns=columns)

    df = pd.DataFrame(rows, columns=list(columns.keys()))
    df["Added Date Time"] = pd.to_datetime(
        df["Added Date Time"], format="ISO8601", utc=True, errors="coerce"
    )

    return df


@log
def list_share_subscription_policies(
    share_subscription: str | UUID, workspace: Optional[str | UUID] = None
) -> pd.DataFrame:
    """
    Shows the read-only policies (i.e. expiration) that govern the use of the shared data of the specified Share Subscription.
    The list is empty until the Share Subscription has been synchronized.

    This is a wrapper function for the following API: `Items - List Share Policies (beta) <https://learn.microsoft.com/rest/api/fabric/sharesubscription/items/list-share-policies(beta)>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share_subscription : str | uuid.UUID
        The name or ID of the Share Subscription.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the policies of the Share Subscription.
    """

    columns = {
        "Policy Id": "string",
        "Policy Type": "string",
        "Expiration Date Time": "datetime",
    }

    _, _, url = _resolve_share_subscription(share_subscription, workspace)

    responses = _base_api(
        request=f"{url}/sharePolicies?beta=True",
        uses_pagination=True,
        client="fabric_sp",
    )

    rows = [
        {
            "Policy Id": p.get("id"),
            "Policy Type": p.get("type"),
            # The expiration may be top-level or nested under 'properties' (as on the producer side).
            "Expiration Date Time": p.get("expirationDateTime")
            or (p.get("properties") or {}).get("expirationDateTime"),
        }
        for r in responses
        for p in r.get("value", [])
    ]

    if not rows:
        return _create_dataframe(columns=columns)

    df = pd.DataFrame(rows, columns=list(columns.keys()))
    df["Expiration Date Time"] = pd.to_datetime(
        df["Expiration Date Time"], format="ISO8601", utc=True, errors="coerce"
    )

    return df
