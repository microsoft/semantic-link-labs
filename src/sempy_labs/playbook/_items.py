import json
import pandas as pd
from os import PathLike
from typing import List, Optional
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

_PLAYBOOK_FORMAT = "PlaybookV1"
_PLAYBOOK_PART = "PlaybookV1.json"

_playbook_columns = {
    "Playbook Name": "string",
    "Playbook Id": "string",
    "Description": "string",
    "Folder Id": "string",
    "Logical Id": "string",
    "Sensitivity Label Id": "string",
    "Tags": "list",
}


def _playbook_to_row(v: dict) -> dict:

    return {
        "Playbook Name": v.get("displayName"),
        "Playbook Id": v.get("id"),
        "Description": v.get("description"),
        "Folder Id": v.get("folderId"),
        "Logical Id": v.get("logicalId"),
        "Sensitivity Label Id": (v.get("sensitivityLabel") or {}).get("id"),
        "Tags": [t.get("displayName") for t in v.get("tags") or []],
    }


def _playbook_definition_payload(definition: dict | List[str]) -> dict:
    """
    Converts a list of section paths or a {"sections": [...]} dictionary into the PlaybookV1 API definition.
    """

    sections = (
        definition.get("sections") if isinstance(definition, dict) else definition
    )
    if not isinstance(sections, list) or not all(isinstance(s, str) for s in sections):
        raise ValueError(
            f"{icons.red_dot} The definition must be a list of section paths (i.e. ['Onboarding', 'Onboarding/New Hires']) "
            "or a dictionary in the format {'sections': [...]}."
        )

    return {
        "format": _PLAYBOOK_FORMAT,
        "parts": [
            {
                "path": _PLAYBOOK_PART,
                "payload": _conv_b64({"sections": sections}),
                "payloadType": "InlineBase64",
            }
        ],
    }


@log
def list_playbooks(
    workspace: Optional[str | UUID] = None,
    recursive: bool = True,
    root_folder: Optional[str | PathLike | UUID] = None,
) -> pd.DataFrame:
    """
    Shows the Playbooks within a workspace.

    This is a wrapper function for the following API: `Items - List Playbooks <https://learn.microsoft.com/rest/api/fabric/playbook/items/list-playbooks>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    recursive : bool, default=True
        If True, lists the Playbooks in the root folder and all of its nested folders.
        If False, lists only the Playbooks directly within the root folder.
    root_folder : str | os.PathLike | uuid.UUID, default=None
        The folder path or ID used as the root folder for listing Playbooks.
        Defaults to None which uses the workspace as the root folder.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the Playbooks within a workspace.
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
        request=_build_url(f"/v1/workspaces/{workspace_id}/playbooks", params),
        uses_pagination=True,
        client="fabric_sp",
    )

    rows = [_playbook_to_row(v) for r in responses for v in r.get("value", [])]

    if not rows:
        return _create_dataframe(columns=_playbook_columns)

    return pd.DataFrame(rows, columns=list(_playbook_columns.keys()))


@log
def get_playbook(
    playbook: str | UUID, workspace: Optional[str | UUID] = None
) -> pd.DataFrame:
    """
    Shows the properties of the specified Playbook.

    This is a wrapper function for the following API: `Items - Get Playbook <https://learn.microsoft.com/rest/api/fabric/playbook/items/get-playbook>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the properties of the specified Playbook.
    """

    workspace_id = resolve_workspace_id(workspace)
    item_id = resolve_item_id(item=playbook, type="Playbook", workspace=workspace_id)

    result = _base_api(
        request=f"/v1/workspaces/{workspace_id}/playbooks/{item_id}",
        client="fabric_sp",
    ).json()

    return pd.DataFrame(
        [_playbook_to_row(result)], columns=list(_playbook_columns.keys())
    )


@log
def create_playbook(
    name: str,
    definition: Optional[dict | List[str]] = None,
    description: Optional[str] = None,
    folder: Optional[str | PathLike] = None,
    workspace: Optional[str | UUID] = None,
):
    """
    Creates a Playbook.

    This is a wrapper function for the following API: `Items - Create Playbook <https://learn.microsoft.com/rest/api/fabric/playbook/items/create-playbook>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    name : str
        The name of the Playbook.
    definition : dict | List[str], default=None
        The section hierarchy of the Playbook, either as a list of section paths
        (i.e. ['Onboarding', 'Onboarding/New Hires', 'Research']) or as a dictionary in the format
        returned by :func:`get_playbook_definition` (i.e. {'sections': [...]}).
        Defaults to None which creates an empty Playbook.
    description : str, default=None
        A description of the Playbook. Maximum length is 256 characters.
    folder : str | os.PathLike, default=None
        The folder within the workspace where the Playbook will be created.
        Defaults to None which places the Playbook in the root of the workspace.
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
        type="Playbook",
        description=description,
        definition=(
            _playbook_definition_payload(definition) if definition is not None else None
        ),
        folder=folder,
        workspace=workspace,
    )


@log
def delete_playbook(playbook: str | UUID, workspace: Optional[str | UUID] = None):
    """
    Deletes a Playbook.

    This is a wrapper function for the following API: `Items - Delete Playbook <https://learn.microsoft.com/rest/api/fabric/playbook/items/delete-playbook>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    """

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)
    item_name, item_id = resolve_item_name_and_id(
        item=playbook, type="Playbook", workspace=workspace_id
    )

    _base_api(
        request=f"/v1/workspaces/{workspace_id}/playbooks/{item_id}",
        method="delete",
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The '{item_name}' Playbook has been deleted from the '{workspace_name}' workspace."
    )


@log
def get_playbook_definition(
    playbook: str | UUID,
    workspace: Optional[str | UUID] = None,
    return_dataframe: bool = False,
) -> dict | pd.DataFrame:
    """
    Gets the definition (section hierarchy) of the specified Playbook.

    This is a wrapper function for the following API: `Items - Get Playbook Definition <https://learn.microsoft.com/rest/api/fabric/playbook/items/get-playbook-definition>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    return_dataframe : bool, default=False
        If True, returns a pandas dataframe of the definition parts (payloads in base64 format).
        If False, returns the decoded contents of 'PlaybookV1.json' as a dictionary.

    Returns
    -------
    dict | pandas.DataFrame
        The Playbook definition. The dictionary is in the format {'sections': ['Onboarding', 'Onboarding/New Hires', ...]}
        and can be modified and passed to :func:`update_playbook_definition`.
    """

    workspace_id = resolve_workspace_id(workspace)
    item_id = resolve_item_id(item=playbook, type="Playbook", workspace=workspace_id)

    result = _base_api(
        request=f"/v1/workspaces/{workspace_id}/playbooks/{item_id}/getDefinition?format={_PLAYBOOK_FORMAT}",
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
        (p.get("payload") for p in parts if p.get("path") == _PLAYBOOK_PART), None
    )

    return json.loads(_decode_b64(payload)) if payload else {"sections": []}


@log
def update_playbook_definition(
    playbook: str | UUID,
    definition: dict | List[str],
    workspace: Optional[str | UUID] = None,
):
    """
    Overrides the definition (section hierarchy) of the specified Playbook.

    The Playbook is reconciled to the complete section hierarchy in the supplied definition.
    Sections omitted from the definition, and the content under them, are removed.

    This is a wrapper function for the following API: `Items - Update Playbook Definition <https://learn.microsoft.com/rest/api/fabric/playbook/items/update-playbook-definition>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    definition : dict | List[str]
        The complete desired section hierarchy of the Playbook, either as a list of section paths
        (i.e. ['Onboarding', 'Onboarding/New Hires', 'Research']) or as a dictionary in the format
        returned by :func:`get_playbook_definition` (i.e. {'sections': [...]}).
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    """

    payload = {"definition": _playbook_definition_payload(definition)}

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)
    item_name, item_id = resolve_item_name_and_id(
        item=playbook, type="Playbook", workspace=workspace_id
    )

    _base_api(
        request=f"/v1/workspaces/{workspace_id}/playbooks/{item_id}/updateDefinition",
        method="post",
        payload=payload,
        status_codes=[200, 202],
        lro_return_status_code=True,
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The definition of the '{item_name}' Playbook within the '{workspace_name}' workspace has been updated."
    )
