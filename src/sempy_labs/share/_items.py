import base64
import json
import pandas as pd
from datetime import datetime, timezone
from os import PathLike
from typing import List, Optional, Tuple
from uuid import UUID
import sempy.fabric as fabric
from sempy._utils._log import log
from sempy_labs._helper_functions import (
    resolve_workspace_id,
    resolve_workspace_name_and_id,
    resolve_item_id,
    resolve_item_name_and_id,
    _base_api,
    _build_url,
    _conv_b64,
    _create_dataframe,
    _decode_b64,
    _is_valid_uuid,
    create_item,
)
import sempy_labs._icons as icons

_SHARE_DEFINITION_PART = "share.json"
_SHARE_AS_TYPES = ["Self", "MirroredOneLake"]

_share_columns = {
    "Share Name": "string",
    "Share Id": "string",
    "Description": "string",
    "Folder Id": "string",
    "Invitation Url": "string",
    "Share Status": "string",
    "Share Version": "string",
}


def _share_to_row(v: dict) -> dict:

    properties = v.get("properties") or {}
    return {
        "Share Name": v.get("displayName"),
        "Share Id": v.get("id"),
        "Description": v.get("description"),
        "Folder Id": v.get("folderId"),
        "Invitation Url": properties.get("invitationUrl"),
        "Share Status": properties.get("shareStatus"),
        "Share Version": properties.get("shareVersion"),
    }


def _encode_share_definition(definition: dict) -> dict:
    """
    Converts a share definition into the API format (base64-encoded payloads).

    Accepts the decoded contents of 'share.json' (as returned by get_share_definition),
    or a definition with parts ({"definition": {"parts": [...]}} or {"parts": [...]}) whose payloads may be
    dictionaries (JSON), bytes or base64-encoded strings.
    """

    if not isinstance(definition, dict):
        raise ValueError(f"{icons.red_dot} The definition must be a dictionary.")

    definition = definition.get("definition", definition)
    if "parts" not in definition:
        return {
            "parts": [
                {
                    "path": _SHARE_DEFINITION_PART,
                    "payload": _conv_b64(definition),
                    "payloadType": "InlineBase64",
                }
            ]
        }

    parts = []
    for part in definition.get("parts") or []:
        payload = part.get("payload")
        if isinstance(payload, (dict, list)):
            payload = _conv_b64(payload)
        elif isinstance(payload, bytes):
            payload = base64.b64encode(payload).decode("utf-8")
        elif not isinstance(payload, str):
            raise ValueError(
                f"{icons.red_dot} The payload of the '{part.get('path')}' part must be a dictionary, bytes or a base64-encoded string."
            )
        parts.append(
            {
                "path": part.get("path"),
                "payload": payload,
                "payloadType": "InlineBase64",
            }
        )
    if not parts:
        raise ValueError(
            f"{icons.red_dot} The definition must contain a non-empty 'parts' list."
        )

    return {"parts": parts}


def _build_share_assets(assets: List[str | UUID | dict], workspace_id: str) -> list:
    """
    Converts assets (item names/IDs or dictionaries) into the API format. Assets must be in the share's workspace.
    """

    if not assets:
        raise ValueError(f"{icons.red_dot} At least one asset must be specified.")

    workspace_items = None
    result = []
    for asset in assets:
        if isinstance(asset, dict) and isinstance(asset.get("item"), dict):
            result.append(asset)
            continue

        spec = asset if isinstance(asset, dict) else {"item": asset}
        item, item_type = spec.get("item"), spec.get("type")
        share_as = spec.get("shareAs", "Self")
        if share_as not in _SHARE_AS_TYPES:
            raise ValueError(
                f"{icons.red_dot} Invalid shareAs '{share_as}'. Valid options: {_SHARE_AS_TYPES}."
            )

        if _is_valid_uuid(str(item)):
            item_id = str(item)
        elif item_type:
            item_id = str(
                resolve_item_id(item=item, type=item_type, workspace=workspace_id)
            )
        else:
            # Names are only unique per item type, so a name without a type must match a single item.
            if workspace_items is None:
                workspace_items = fabric.list_items(workspace=workspace_id)
            matches = workspace_items[workspace_items["Display Name"] == item]
            if len(matches) != 1:
                raise ValueError(
                    f"{icons.red_dot} The '{item}' asset matches {len(matches)} items in the workspace. "
                    "Specify it as {'item': ..., 'type': ...} or by ID."
                )
            item_id = str(matches["Id"].iloc[0])

        result.append(
            {
                "item": {
                    "referenceType": "ById",
                    "workspaceId": workspace_id,
                    "itemId": item_id,
                },
                "shareAs": share_as,
            }
        )

    return result


def _build_share_recipients(recipients: List[dict]) -> list:
    """
    Converts recipient dictionaries into the API format, inferring the recipient type when omitted.
    """

    if not recipients:
        raise ValueError(f"{icons.red_dot} At least one recipient must be specified.")

    result = []
    for recipient in recipients:
        if not isinstance(recipient, dict) or not recipient.get("tenantId"):
            raise ValueError(
                f"{icons.red_dot} Each recipient must be a dictionary with a 'tenantId' and either 'userPrincipalName', 'email' or 'principalId'."
            )
        recipient = dict(recipient)
        if "type" not in recipient:
            recipient["type"] = (
                "ServicePrincipal" if recipient.get("principalId") else "User"
            )
        if recipient["type"] == "User" and bool(
            recipient.get("userPrincipalName")
        ) == bool(recipient.get("email")):
            raise ValueError(
                f"{icons.red_dot} A user recipient must have either a 'userPrincipalName' or an 'email', but not both."
            )
        if recipient["type"] == "ServicePrincipal" and not recipient.get("principalId"):
            raise ValueError(
                f"{icons.red_dot} A service principal recipient must have a 'principalId'."
            )
        result.append(recipient)

    return result


def _format_expiration(expiration_date_time: str | datetime) -> str:

    if isinstance(expiration_date_time, str):
        return expiration_date_time
    if expiration_date_time.tzinfo is None:
        expiration_date_time = expiration_date_time.replace(tzinfo=timezone.utc)

    return expiration_date_time.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _resolve_share(
    share: str | UUID, workspace: Optional[str | UUID]
) -> Tuple[str, str, str, str]:
    """
    Returns the workspace name, the workspace ID, the share name and the base URL of the share.
    """

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)
    share_name, share_id = resolve_item_name_and_id(
        item=share, type="Share", workspace=workspace_id
    )

    return (
        workspace_name,
        workspace_id,
        share_name,
        f"/v1/workspaces/{workspace_id}/shares/{share_id}",
    )


@log
def list_shares(
    workspace: Optional[str | UUID] = None,
    recursive: bool = True,
    root_folder: Optional[str | PathLike | UUID] = None,
) -> pd.DataFrame:
    """
    Shows the shares within a workspace.

    This is a wrapper function for the following API: `Items - List Shares <https://learn.microsoft.com/rest/api/fabric/share/items/list-shares>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    recursive : bool, default=True
        If True, lists the shares in the root folder and all of its nested folders.
        If False, lists only the shares directly within the root folder.
    root_folder : str | os.PathLike | uuid.UUID, default=None
        The folder path or ID used as the root folder for listing shares.
        Defaults to None which uses the workspace as the root folder.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the shares within a workspace.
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
        request=_build_url(f"/v1/workspaces/{workspace_id}/shares", params),
        uses_pagination=True,
        client="fabric_sp",
    )

    rows = [_share_to_row(v) for r in responses for v in r.get("value", [])]

    if not rows:
        return _create_dataframe(columns=_share_columns)

    return pd.DataFrame(rows, columns=list(_share_columns.keys()))


@log
def get_share(
    share: str | UUID, workspace: Optional[str | UUID] = None
) -> pd.DataFrame:
    """
    Shows the properties of the specified share.

    This is a wrapper function for the following API: `Items - Get Share <https://learn.microsoft.com/rest/api/fabric/share/items/get-share>`_.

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
        A pandas dataframe showing the properties of the specified share.
    """

    workspace_id = resolve_workspace_id(workspace)
    share_id = resolve_item_id(item=share, type="Share", workspace=workspace_id)

    result = _base_api(
        request=f"/v1/workspaces/{workspace_id}/shares/{share_id}",
        client="fabric_sp",
    ).json()

    return pd.DataFrame([_share_to_row(result)], columns=list(_share_columns.keys()))


@log
def create_share(
    name: str,
    description: Optional[str] = None,
    definition: Optional[dict] = None,
    folder: Optional[str | PathLike] = None,
    workspace: Optional[str | UUID] = None,
):
    """
    Creates a share.

    A share created without a definition is empty; add content with :func:`initialize_share` or by updating its definition.

    This is a wrapper function for the following API: `Items - Create Share <https://learn.microsoft.com/rest/api/fabric/share/items/create-share>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    name : str
        The name of the share.
    description : str, default=None
        A description of the share. Maximum length is 256 characters.
    definition : dict, default=None
        The share definition: either the contents of 'share.json' (assets, recipients and policies) in the format returned by
        :func:`get_share_definition`, or a definition with parts ({"parts": [...]}).
        Defaults to None which creates an empty share.
    folder : str | os.PathLike, default=None
        The folder within the workspace where the share will be created.
        Defaults to None which places the share in the root of the workspace.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    """

    if description is not None and len(description) > 256:
        raise ValueError(
            f"{icons.red_dot} The 'description' parameter cannot exceed 256 characters."
        )

    create_item(
        name=name,
        type="Share",
        description=description,
        definition=(
            _encode_share_definition(definition) if definition is not None else None
        ),
        folder=folder,
        workspace=workspace,
    )


@log
def delete_share(share: str | UUID, workspace: Optional[str | UUID] = None):
    """
    Deletes a share.

    This is a wrapper function for the following API: `Items - Delete Share <https://learn.microsoft.com/rest/api/fabric/share/items/delete-share>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share : str | uuid.UUID
        The name or ID of the share.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    """

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)
    share_name, share_id = resolve_item_name_and_id(
        item=share, type="Share", workspace=workspace_id
    )

    _base_api(
        request=f"/v1/workspaces/{workspace_id}/shares/{share_id}",
        method="delete",
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The '{share_name}' share has been deleted from the '{workspace_name}' workspace."
    )


@log
def get_share_definition(
    share: str | UUID,
    workspace: Optional[str | UUID] = None,
    return_dataframe: bool = False,
) -> dict | pd.DataFrame:
    """
    Gets the definition (assets, recipients and policies) of the specified share.
    Runtime state such as the invitation URL, share status and share version is not part of the definition.

    This is a wrapper function for the following API: `Items - Get Share Definition <https://learn.microsoft.com/rest/api/fabric/share/items/get-share-definition>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share : str | uuid.UUID
        The name or ID of the share.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    return_dataframe : bool, default=False
        If True, returns a pandas dataframe of the definition parts (payloads in base64 format).
        If False, returns the decoded contents of 'share.json' as a dictionary.

    Returns
    -------
    dict | pandas.DataFrame
        The share definition. The dictionary can be modified and passed to :func:`update_share_definition`.
    """

    workspace_id = resolve_workspace_id(workspace)
    share_id = resolve_item_id(item=share, type="Share", workspace=workspace_id)

    result = _base_api(
        request=f"/v1/workspaces/{workspace_id}/shares/{share_id}/getDefinition",
        method="post",
        status_codes=None,
        lro_return_json=True,
        client="fabric_sp",
    )

    parts = (result.get("definition") or {}).get("parts", [])
    if return_dataframe:
        return pd.json_normalize(parts).rename(
            columns={
                "path": "Path",
                "payload": "Payload",
                "payloadType": "Payload Type",
            }
        )

    payload = next(
        (p.get("payload") for p in parts if p.get("path") == _SHARE_DEFINITION_PART),
        None,
    )

    return json.loads(_decode_b64(payload)) if payload else {}


@log
def update_share_definition(
    share: str | UUID,
    definition: dict,
    update_metadata: bool = False,
    workspace: Optional[str | UUID] = None,
):
    """
    Overrides the definition of the specified share. The supplied definition replaces the share's assets, recipients and policies.

    This is a wrapper function for the following API: `Items - Update Share Definition <https://learn.microsoft.com/rest/api/fabric/share/items/update-share-definition>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share : str | uuid.UUID
        The name or ID of the share.
    definition : dict
        The share definition: either the contents of 'share.json' (assets, recipients and policies) in the format returned by
        :func:`get_share_definition`, or a definition with parts ({"parts": [...]}) whose payloads may be dictionaries,
        bytes or base64-encoded strings.
    update_metadata : bool, default=False
        If True and the definition includes a '.platform' part, the share's metadata is updated using the metadata in the '.platform' part.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    """

    payload = {"definition": _encode_share_definition(definition)}

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)
    share_name, share_id = resolve_item_name_and_id(
        item=share, type="Share", workspace=workspace_id
    )

    url = f"/v1/workspaces/{workspace_id}/shares/{share_id}/updateDefinition"
    if update_metadata:
        url += "?updateMetadata=True"

    _base_api(
        request=url,
        method="post",
        payload=payload,
        status_codes=[200, 202],
        lro_return_status_code=True,
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The definition of the '{share_name}' share within the '{workspace_name}' workspace has been updated."
    )


@log
def initialize_share(
    share: str | UUID,
    assets: List[str | UUID | dict],
    recipients: List[dict],
    expiration_date_time: Optional[str | datetime] = None,
    workspace: Optional[str | UUID] = None,
) -> pd.DataFrame:
    """
    Initializes an existing share by atomically adding assets, recipients and an optional expiration policy.
    A share can only be initialized once.

    This is a wrapper function for the following API: `Items - Initialize Share (beta) <https://learn.microsoft.com/rest/api/fabric/share/items/initialize-share(beta)>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share : str | uuid.UUID
        The name or ID of the share.
    assets : List[str | uuid.UUID | dict]
        The items to share. They must be in the share's workspace. Each asset can be:

        * An item name or ID (shared as its own item type).
        * A dictionary in the format {"item": name or ID, "type": item type (optional, required if the name is not unique), "shareAs": "Self" or "MirroredOneLake" (optional, defaults to "Self")}.
    recipients : List[dict]
        The recipients of the share. Each recipient is a dictionary with the recipient's home 'tenantId' and either:

        * 'userPrincipalName' or 'email' for a user (i.e. {"userPrincipalName": "dana@fabrikam.com", "tenantId": "..."}).
        * 'principalId' (object ID) for a service principal (i.e. {"principalId": "...", "tenantId": "..."}).

        The recipient 'type' is inferred if omitted.
    expiration_date_time : str | datetime.datetime, default=None
        The date and time (UTC) at which the share expires, i.e. '2026-12-31T23:59:59Z'. Datetimes without a timezone are treated as UTC.
        Defaults to None which means the share does not expire.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the properties of the initialized share, including its invitation URL.
    """

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)
    share_name, share_id = resolve_item_name_and_id(
        item=share, type="Share", workspace=workspace_id
    )

    payload = {
        "assets": _build_share_assets(assets, workspace_id),
        "recipients": _build_share_recipients(recipients),
    }
    if expiration_date_time is not None:
        payload["sharePolicies"] = [
            {
                "type": "ShareExpiration",
                "properties": {
                    "expirationDateTime": _format_expiration(expiration_date_time)
                },
            }
        ]

    result = _base_api(
        request=f"/v1/workspaces/{workspace_id}/shares/{share_id}/initializeShare?beta=True",
        method="post",
        payload=payload,
        status_codes=[200, 202],
        lro_return_json=True,
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The '{share_name}' share within the '{workspace_name}' workspace has been initialized with "
        f"{len(payload['assets'])} asset(s) and {len(payload['recipients'])} recipient(s)."
    )

    return pd.DataFrame(
        [_share_to_row(result or {})], columns=list(_share_columns.keys())
    )


@log
def preview_share(
    producer_tenant_id: str | UUID,
    producer_workspace_id: str | UUID,
    producer_share_id: str | UUID,
    return_dataframe: bool = True,
) -> pd.DataFrame | dict:
    """
    Previews a share offered to the caller (as a recipient) before accepting it.

    This is a wrapper function for the following API: `Items - Preview Share (beta) <https://learn.microsoft.com/rest/api/fabric/share/items/preview-share(beta)>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    producer_tenant_id : str | uuid.UUID
        The ID of the tenant that owns the share.
    producer_workspace_id : str | uuid.UUID
        The ID of the producer's workspace containing the share.
    producer_share_id : str | uuid.UUID
        The ID of the share.
    return_dataframe : bool, default=True
        If True, returns a pandas dataframe with one row per shared item. If False, returns the API response as a dictionary.

    Returns
    -------
    pandas.DataFrame | dict
        A pandas dataframe showing the items offered in the share along with the producer and expiration details,
        or a dictionary if return_dataframe is set to False.
    """

    for name, value in {
        "producer_tenant_id": producer_tenant_id,
        "producer_workspace_id": producer_workspace_id,
        "producer_share_id": producer_share_id,
    }.items():
        if not _is_valid_uuid(str(value)):
            raise ValueError(f"{icons.red_dot} The '{name}' parameter must be a UUID.")

    result = _base_api(
        request=f"/v1/tenants/{producer_tenant_id}/workspaces/{producer_workspace_id}/shares/{producer_share_id}/preview?beta=True",
        client="fabric_sp",
    ).json()

    if not return_dataframe:
        return result

    columns = {
        "Share Id": "string",
        "Producer Tenant Id": "string",
        "Producer Tenant Name": "string",
        "Producer Verified Domain Name": "string",
        "Shared Date Time": "datetime",
        "Expiration Date Time": "datetime",
        "Item Name": "string",
        "Item Type": "string",
        "Item Id": "string",
        "Item Workspace Id": "string",
        "Share As": "string",
    }

    producer = result.get("producerTenantDetails") or {}
    expiration = next(
        (
            (p.get("properties") or {}).get("expirationDateTime")
            for p in result.get("sharePolicies") or []
            if p.get("type") == "ShareExpiration"
        ),
        None,
    )
    rows = [
        {
            "Share Id": result.get("shareId"),
            "Producer Tenant Id": producer.get("tenantId"),
            "Producer Tenant Name": producer.get("displayName"),
            "Producer Verified Domain Name": producer.get("verifiedDomainName"),
            "Shared Date Time": result.get("sharedDateTime"),
            "Expiration Date Time": expiration,
            "Item Name": i.get("displayName"),
            "Item Type": i.get("itemType"),
            "Item Id": (i.get("item") or {}).get("itemId"),
            "Item Workspace Id": (i.get("item") or {}).get("workspaceId"),
            "Share As": i.get("shareAs"),
        }
        for i in result.get("items") or []
    ]

    if not rows:
        return _create_dataframe(columns=columns)

    df = pd.DataFrame(rows, columns=list(columns.keys()))
    for column in ["Shared Date Time", "Expiration Date Time"]:
        df[column] = pd.to_datetime(
            df[column], format="ISO8601", utc=True, errors="coerce"
        )

    return df
