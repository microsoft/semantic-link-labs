import pandas as pd
from typing import Optional
from uuid import UUID
from sempy._utils._log import log
from sempy_labs._helper_functions import (
    _base_api,
    _build_url,
    _create_dataframe,
)
from sempy_labs.playbook._sections import (
    _resolve_playbook,
    _section_path,
    _encode_path,
    _section_label,
)
import sempy_labs._icons as icons


def _validate_group_name(group: str, parameter: str = "group"):

    if not group or not group.strip() or "/" in group:
        raise ValueError(
            f"{icons.red_dot} The '{parameter}' parameter must be a non-empty group name without '/'."
        )


def _group_path(playbook_name: str, section: Optional[str], *segments: str) -> str:
    """
    Builds the complete logical path (rooted at the Playbook display name) of a section's context root or group.
    """

    return "/".join([_section_path(playbook_name, section), "_context", *segments])


@log
def list_groups(
    playbook: str | UUID,
    section: Optional[str] = None,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
) -> pd.DataFrame:
    """
    Shows the groups within a section of the specified Playbook, in the section's group order.

    This is a wrapper function for the following API: `Groups - List Groups <https://learn.microsoft.com/rest/api/fabric/playbook/groups/list-groups>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    section : str, default=None
        The path of the section, excluding the Playbook name (i.e. 'Onboarding/New Hires'),
        as returned by :func:`sempy_labs.playbook.get_playbook_definition`.
        Defaults to None which resolves to the root section of the Playbook.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    playbook_name : str, default=None
        The display name of the Playbook (the root of section paths). Only used when 'playbook' is an ID.
        Specify it, with the Playbook and workspace as IDs, to skip workspace and item lookups; this is required
        when the caller only has a role on a section of the Playbook (no workspace role).
        Defaults to None which looks up the Playbook name.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the groups within the section.
    """

    columns = {
        "Group Name": "string",
        "Group Path": "string",
    }

    _, playbook_name, sections_url = _resolve_playbook(
        playbook, workspace, playbook_name
    )
    url = f"{sections_url}/{_encode_path(_group_path(playbook_name, section))}"

    rows = []
    params = {"resource": "contextRoot"}
    while True:
        children = (
            _base_api(request=_build_url(url, params), client="fabric_sp")
            .json()
            .get("children")
            or {}
        )
        rows.extend(
            {
                "Group Name": v.get("path", "").rsplit("/", 1)[-1],
                "Group Path": v.get("path"),
            }
            for v in children.get("value", [])
            if v.get("type") == "group"
        )
        # Pagination is not active yet for this API, but the response already supports it.
        continuation_token = children.get("continuationToken")
        if not continuation_token:
            break
        params = {"resource": "contextRoot", "continuationToken": continuation_token}

    if not rows:
        return _create_dataframe(columns=columns)

    return pd.DataFrame(rows, columns=list(columns.keys()))


@log
def get_group(
    playbook: str | UUID,
    group: str,
    section: Optional[str] = None,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
) -> pd.DataFrame:
    """
    Shows the description and contexts of a group within a section of the specified Playbook.

    This is a wrapper function for the following API: `Groups - Get Group <https://learn.microsoft.com/rest/api/fabric/playbook/groups/get-group>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    group : str
        The name of the group.
    section : str, default=None
        The path of the section containing the group, excluding the Playbook name (i.e. 'Onboarding/New Hires').
        Defaults to None which resolves to the root section of the Playbook.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    playbook_name : str, default=None
        The display name of the Playbook (the root of section paths). Only used when 'playbook' is an ID.
        Specify it, with the Playbook and workspace as IDs, to skip workspace and item lookups; this is required
        when the caller only has a role on a section of the Playbook (no workspace role).
        Defaults to None which looks up the Playbook name.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the group. The 'Contexts' column contains the names of the contexts held by the group.
    """

    _validate_group_name(group)

    columns = {
        "Group Name": "string",
        "Group Path": "string",
        "Description": "string",
        "Contexts": "list",
    }

    _, playbook_name, sections_url = _resolve_playbook(
        playbook, workspace, playbook_name
    )
    path = _group_path(playbook_name, section, group)

    response = _base_api(
        request=f"{sections_url}/{_encode_path(path)}?resource=group",
        client="fabric_sp",
    ).json()

    contexts = [
        v.get("path", "").rsplit("/", 1)[-1]
        for v in (response.get("children") or {}).get("value", [])
        if v.get("type") == "context"
    ]

    return pd.DataFrame(
        [
            {
                "Group Name": group,
                "Group Path": path,
                "Description": response.get("description"),
                "Contexts": contexts,
            }
        ],
        columns=list(columns.keys()),
    )


@log
def create_or_update_group(
    playbook: str | UUID,
    group: str,
    section: Optional[str] = None,
    description: Optional[str] = None,
    rename_from: Optional[str] = None,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
):
    """
    Creates, updates or renames a group within a section of the specified Playbook.

    This is a wrapper function for the following API: `Groups - Create Or Update Group <https://learn.microsoft.com/rest/api/fabric/playbook/groups/create-or-update-group>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    group : str
        The name of the group to create or update, or the new name of the group when renaming.
    section : str, default=None
        The path of the section containing the group, excluding the Playbook name (i.e. 'Onboarding/New Hires').
        Defaults to None which resolves to the root section of the Playbook.
    description : str, default=None
        The description of the group. Maximum length is 4000 characters.
        When creating or updating a group, None resets the description to an empty string.
    rename_from : str, default=None
        The current name of the group within the same section. If specified, that group is renamed to 'group'.
        Defaults to None which creates or updates the group.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    playbook_name : str, default=None
        The display name of the Playbook (the root of section paths). Only used when 'playbook' is an ID.
        Specify it, with the Playbook and workspace as IDs, to skip workspace and item lookups; this is required
        when the caller only has a role on a section of the Playbook (no workspace role).
        Defaults to None which looks up the Playbook name.
    """

    _validate_group_name(group)
    if rename_from is not None:
        _validate_group_name(rename_from, "rename_from")
    if description is not None and len(description) > 4000:
        raise ValueError(
            f"{icons.red_dot} The 'description' parameter cannot exceed 4000 characters."
        )

    workspace_name, playbook_name, sections_url = _resolve_playbook(
        playbook, workspace, playbook_name
    )
    path = _group_path(playbook_name, section, group)

    headers = None
    payload = {} if description is None else {"description": description}
    if rename_from is not None:
        headers = {
            "x-ms-rename-source": _encode_path(
                _group_path(playbook_name, section, rename_from)
            )
        }
        payload = None if description is None else payload

    response = _base_api(
        request=f"{sections_url}/{_encode_path(path)}?resource=group",
        method="put",
        payload=payload,
        headers=headers,
        status_codes=[200, 201],
        client="fabric_sp",
    )

    if rename_from is not None:
        message = f"The '{rename_from}' group has been renamed to '{group}'"
    else:
        message = f"The '{group}' group has been {'created' if response.status_code == 201 else 'updated'}"

    print(
        f"{icons.green_dot} {message} within the {_section_label(section)} of the '{playbook_name}' Playbook within the '{workspace_name}' workspace."
    )


@log
def delete_group(
    playbook: str | UUID,
    group: str,
    section: Optional[str] = None,
    recursive: bool = False,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
):
    """
    Deletes a group within a section of the specified Playbook.

    This is a wrapper function for the following API: `Groups - Delete Group <https://learn.microsoft.com/rest/api/fabric/playbook/groups/delete-group>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    group : str
        The name of the group.
    section : str, default=None
        The path of the section containing the group, excluding the Playbook name (i.e. 'Onboarding/New Hires').
        Defaults to None which resolves to the root section of the Playbook.
    recursive : bool, default=False
        If True, deletes the group and all of the contexts it holds.
        If False, the group is only deleted if it is empty.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    playbook_name : str, default=None
        The display name of the Playbook (the root of section paths). Only used when 'playbook' is an ID.
        Specify it, with the Playbook and workspace as IDs, to skip workspace and item lookups; this is required
        when the caller only has a role on a section of the Playbook (no workspace role).
        Defaults to None which looks up the Playbook name.
    """

    _validate_group_name(group)

    workspace_name, playbook_name, sections_url = _resolve_playbook(
        playbook, workspace, playbook_name
    )
    path = _group_path(playbook_name, section, group)

    params = {"resource": "group"}
    if recursive:
        params["recursive"] = "true"

    _base_api(
        request=_build_url(f"{sections_url}/{_encode_path(path)}", params),
        method="delete",
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The '{group}' group has been {'recursively ' if recursive else ''}deleted from the {_section_label(section)} "
        f"of the '{playbook_name}' Playbook within the '{workspace_name}' workspace."
    )
