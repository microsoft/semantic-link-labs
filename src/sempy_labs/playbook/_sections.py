import pandas as pd
from typing import List, Optional, Tuple
from urllib.parse import quote
from uuid import UUID
from sempy._utils._log import log
from sempy_labs._helper_functions import (
    resolve_workspace_name_and_id,
    resolve_item_id,
    resolve_item_name_and_id,
    _base_api,
    _build_url,
    _get_fabric_context_setting,
    _is_valid_uuid,
)
import sempy_labs._icons as icons


def _resolve_playbook(
    playbook: str | UUID,
    workspace: Optional[str | UUID],
    playbook_name: Optional[str] = None,
) -> Tuple[str, str, str]:
    """
    Returns the workspace label, the Playbook name (the root of section paths) and the base URL of the Playbook's sections API.

    Callers may only hold a role on a Playbook section (no workspace or item role), so IDs are used as-is and the
    Playbook name is taken from 'playbook_name' (or 'playbook' when it is a name) instead of being looked up.
    Names still require workspace access to resolve to IDs. The workspace label is the workspace name when it is
    known without a lookup, otherwise the workspace ID.
    """

    if workspace is None:
        workspace_id = workspace_label = _get_fabric_context_setting(
            name="trident.workspace.id"
        )
    elif _is_valid_uuid(str(workspace)):
        workspace_id = workspace_label = str(workspace)
    else:
        workspace_label, workspace_id = resolve_workspace_name_and_id(workspace)

    if _is_valid_uuid(str(playbook)):
        playbook_id = str(playbook)
        if playbook_name is None:
            playbook_name, _ = resolve_item_name_and_id(
                item=playbook_id, type="Playbook", workspace=workspace_id
            )
    else:
        if playbook_name is not None and playbook_name != playbook:
            raise ValueError(
                f"{icons.red_dot} The 'playbook_name' parameter ('{playbook_name}') does not match the 'playbook' name ('{playbook}'). "
                "Specify 'playbook_name' only when 'playbook' is an ID."
            )
        playbook_name = str(playbook)
        playbook_id = resolve_item_id(
            item=playbook, type="Playbook", workspace=workspace_id
        )

    return (
        workspace_label,
        playbook_name,
        f"/v1/workspaces/{workspace_id}/playbooks/{playbook_id}/sections",
    )


def _section_segments(section: Optional[str]) -> List[str]:

    return [s for s in (section or "").strip("/").split("/") if s]


def _section_path(playbook_name: str, section: Optional[str]) -> str:
    """
    Builds the complete logical path of a section, rooted at the Playbook display name.
    """

    return "/".join([playbook_name, *_section_segments(section)])


def _encode_path(path: str) -> str:

    # Each segment is percent-encoded while the '/' separators stay literal.
    return "/".join(quote(segment, safe="") for segment in path.split("/"))


def _section_label(section: Optional[str]) -> str:

    section = "/".join(_section_segments(section))

    return f"'{section}' section" if section else "root section"


def _validate_section(section: Optional[str]) -> str:

    segments = _section_segments(section)
    if not segments:
        raise ValueError(
            f"{icons.red_dot} The 'section' parameter must be the path of a section (i.e. 'Sales' or 'Sales/EMEA'). The root section cannot be used."
        )

    return "/".join(segments)


@log
def get_section(
    playbook: str | UUID,
    section: Optional[str] = None,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
) -> pd.DataFrame:
    """
    Shows the description and immediate child sections of a section of the specified Playbook.

    This is a wrapper function for the following API: `Sections - Get Section <https://learn.microsoft.com/rest/api/fabric/playbook/sections/get-section>`_.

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
        A pandas dataframe showing the section. The 'Child Sections' column contains the names of the section's immediate child sections
        (only those visible to the caller).
    """

    columns = {
        "Section Name": "string",
        "Section Path": "string",
        "Description": "string",
        "Child Sections": "list",
    }

    _, playbook_name, sections_url = _resolve_playbook(
        playbook, workspace, playbook_name
    )
    path = _section_path(playbook_name, section)

    response = _base_api(
        request=f"{sections_url}/{_encode_path(path)}?resource=section",
        client="fabric_sp",
    ).json()

    child_sections = [
        v.get("path", "").rsplit("/", 1)[-1]
        for v in (response.get("children") or {}).get("value", [])
        if v.get("type") == "section"
    ]

    return pd.DataFrame(
        [
            {
                "Section Name": path.rsplit("/", 1)[-1],
                "Section Path": path,
                "Description": response.get("description"),
                "Child Sections": child_sections,
            }
        ],
        columns=list(columns.keys()),
    )


@log
def create_or_update_section(
    playbook: str | UUID,
    section: str,
    description: Optional[str] = None,
    rename_from: Optional[str] = None,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
):
    """
    Creates, updates or renames a section of the specified Playbook.

    This is a wrapper function for the following API: `Sections - Create Or Update Section <https://learn.microsoft.com/rest/api/fabric/playbook/sections/create-or-update-section>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    section : str
        The path of the section to create or update, excluding the Playbook name (i.e. 'Onboarding/New Hires').
        When renaming, this is the new path of the section.
    description : str, default=None
        The description of the section. Maximum length is 4000 characters.
        When creating or updating a section, None resets the description to an empty string.
    rename_from : str, default=None
        The current name of the section. If specified, the section with this name under the same parent is renamed to the last segment of 'section'.
        Only the name can change; a section cannot be moved to a different parent.
        Defaults to None which creates or updates the section.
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

    section = _validate_section(section)
    if rename_from is not None and (not rename_from.strip() or "/" in rename_from):
        raise ValueError(
            f"{icons.red_dot} The 'rename_from' parameter must be the current name of the section without '/'. A section can only be renamed within its current parent."
        )
    if description is not None and len(description) > 4000:
        raise ValueError(
            f"{icons.red_dot} The 'description' parameter cannot exceed 4000 characters."
        )

    workspace_name, playbook_name, sections_url = _resolve_playbook(
        playbook, workspace, playbook_name
    )
    path = _section_path(playbook_name, section)

    headers = None
    payload = {} if description is None else {"description": description}
    if rename_from is not None:
        parent = section.rsplit("/", 1)[0] if "/" in section else None
        headers = {
            "x-ms-rename-source": _encode_path(
                _section_path(
                    playbook_name, f"{parent}/{rename_from}" if parent else rename_from
                )
            )
        }
        payload = None if description is None else payload

    response = _base_api(
        request=f"{sections_url}/{_encode_path(path)}?resource=section",
        method="put",
        payload=payload,
        headers=headers,
        status_codes=[200, 201],
        client="fabric_sp",
    )

    if rename_from is not None:
        message = f"The '{rename_from}' section has been renamed to '{section.rsplit('/', 1)[-1]}'"
    else:
        message = f"The '{section}' section has been {'created' if response.status_code == 201 else 'updated'}"

    print(
        f"{icons.green_dot} {message} within the '{playbook_name}' Playbook within the '{workspace_name}' workspace."
    )


@log
def delete_section(
    playbook: str | UUID,
    section: str,
    recursive: bool = False,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
):
    """
    Deletes a section of the specified Playbook.

    This is a wrapper function for the following API: `Sections - Delete Section <https://learn.microsoft.com/rest/api/fabric/playbook/sections/delete-section>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    section : str
        The path of the section, excluding the Playbook name (i.e. 'Onboarding/New Hires').
    recursive : bool, default=False
        If True, deletes the section and everything beneath it (child sections, groups and contexts).
        If False, the section is only deleted if it contains no child section or stored context.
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

    section = _validate_section(section)

    workspace_name, playbook_name, sections_url = _resolve_playbook(
        playbook, workspace, playbook_name
    )
    path = _section_path(playbook_name, section)

    params = {"resource": "section"}
    if recursive:
        params["recursive"] = "true"

    _base_api(
        request=_build_url(f"{sections_url}/{_encode_path(path)}", params),
        method="delete",
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The '{section}' section has been {'recursively ' if recursive else ''}deleted from the '{playbook_name}' Playbook "
        f"within the '{workspace_name}' workspace."
    )
