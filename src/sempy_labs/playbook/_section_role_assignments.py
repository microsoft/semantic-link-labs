import pandas as pd
from typing import Literal, Optional
from uuid import UUID
from sempy._utils._log import log
from sempy_labs._helper_functions import (
    _base_api,
    _build_url,
    _create_dataframe,
    _is_valid_uuid,
)
from sempy_labs.playbook._sections import (
    _resolve_playbook,
    _section_path,
    _encode_path,
    _section_label,
)
import sempy_labs._icons as icons

_SECTION_ROLES = ["User", "Curator"]
_PRINCIPAL_TYPES = ["User", "Group", "ServicePrincipal"]


def _validate_role(role: str) -> str:

    match = next((r for r in _SECTION_ROLES if r.lower() == str(role).lower()), None)
    if match is None:
        raise ValueError(
            f"{icons.red_dot} Invalid role '{role}'. Valid options: {_SECTION_ROLES}."
        )

    return match


def _validate_principal_id(principal_id: str | UUID) -> str:

    if not _is_valid_uuid(str(principal_id)):
        raise ValueError(
            f"{icons.red_dot} The 'principal_id' parameter must be the Microsoft Entra object ID (UUID) of the principal."
        )

    return str(principal_id)


def _role_assignments_url(
    playbook: str | UUID,
    section: Optional[str],
    workspace: Optional[str | UUID],
    playbook_name: Optional[str] = None,
):

    workspace_name, playbook_name, sections_url = _resolve_playbook(
        playbook, workspace, playbook_name
    )
    path = _encode_path(_section_path(playbook_name, section))

    return workspace_name, playbook_name, f"{sections_url}/roleAssignments/{path}"


@log
def list_section_role_assignments(
    playbook: str | UUID,
    section: Optional[str] = None,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
) -> pd.DataFrame:
    """
    Shows the role assignments made directly on a section of the specified Playbook. Inherited access is not returned.

    This is a wrapper function for the following API:
        `Section Role Assignments - List Section Role Assignments <https://learn.microsoft.com/rest/api/fabric/playbook/section-role-assignments/list-section-role-assignments>`_.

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
        A pandas dataframe showing the direct role assignments on the section.
    """

    columns = {
        "Principal Id": "string",
        "Principal Name": "string",
        "Principal Type": "string",
        "Role": "string",
    }

    _, _, url = _role_assignments_url(playbook, section, workspace, playbook_name)

    responses = _base_api(request=url, uses_pagination=True, client="fabric_sp")

    rows = []
    for r in responses:
        for v in r.get("value", []):
            principal = v.get("principal") or {}
            rows.append(
                {
                    "Principal Id": principal.get("id"),
                    "Principal Name": principal.get("displayName"),
                    "Principal Type": principal.get("type"),
                    "Role": v.get("role"),
                }
            )

    if not rows:
        return _create_dataframe(columns=columns)

    return pd.DataFrame(rows, columns=list(columns.keys()))


@log
def add_section_role_assignment(
    playbook: str | UUID,
    principal_id: str | UUID,
    principal_type: Literal["User", "Group", "ServicePrincipal"],
    role: Literal["User", "Curator"],
    section: Optional[str] = None,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
):
    """
    Adds a direct role assignment on a section of the specified Playbook for a user, security group, service principal or managed identity.

    This is a wrapper function for the following API:
        `Section Role Assignments - Add Section Role Assignment <https://learn.microsoft.com/rest/api/fabric/playbook/section-role-assignments/add-section-role-assignment>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    principal_id : str | uuid.UUID
        The Microsoft Entra object ID of the principal.
    principal_type : typing.Literal["User", "Group", "ServicePrincipal"]
        The type of the principal. Use 'ServicePrincipal' for managed identities.
    role : typing.Literal["User", "Curator"]
        The role to grant. 'User' grants access to the section without curation rights.
        'Curator' grants access and the ability to configure the section and its descendants.
    section : str, default=None
        The path of the section, excluding the Playbook name (i.e. 'Onboarding/New Hires').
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
    """

    principal_id = _validate_principal_id(principal_id)
    role = _validate_role(role)
    principal_type = next(
        (t for t in _PRINCIPAL_TYPES if t.lower() == str(principal_type).lower()),
        None,
    )
    if principal_type is None:
        raise ValueError(
            f"{icons.red_dot} Invalid principal_type. Valid options: {_PRINCIPAL_TYPES}."
        )

    workspace_name, playbook_name, url = _role_assignments_url(
        playbook, section, workspace, playbook_name
    )

    _base_api(
        request=url,
        method="post",
        payload={
            "principal": {"id": principal_id, "type": principal_type},
            "role": role,
        },
        status_codes=201,
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The '{principal_id}' {principal_type} has been granted the '{role}' role on the {_section_label(section)} "
        f"of the '{playbook_name}' Playbook within the '{workspace_name}' workspace."
    )


@log
def update_section_role_assignment(
    playbook: str | UUID,
    principal_id: str | UUID,
    role: Literal["User", "Curator"],
    section: Optional[str] = None,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
):
    """
    Updates the role of a direct role assignment on a section of the specified Playbook.

    This is a wrapper function for the following API:
        `Section Role Assignments - Update Section Role Assignment <https://learn.microsoft.com/rest/api/fabric/playbook/section-role-assignments/update-section-role-assignment>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    principal_id : str | uuid.UUID
        The Microsoft Entra object ID of the principal.
    role : typing.Literal["User", "Curator"]
        The new role. 'User' grants access to the section without curation rights.
        'Curator' grants access and the ability to configure the section and its descendants.
    section : str, default=None
        The path of the section, excluding the Playbook name (i.e. 'Onboarding/New Hires').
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
    """

    principal_id = _validate_principal_id(principal_id)
    role = _validate_role(role)

    workspace_name, playbook_name, url = _role_assignments_url(
        playbook, section, workspace, playbook_name
    )

    _base_api(
        request=_build_url(url, {"principalId": principal_id}),
        method="patch",
        payload={"role": role},
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The role of the '{principal_id}' principal on the {_section_label(section)} of the '{playbook_name}' Playbook "
        f"within the '{workspace_name}' workspace has been updated to '{role}'."
    )


@log
def delete_section_role_assignment(
    playbook: str | UUID,
    principal_id: str | UUID,
    section: Optional[str] = None,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
):
    """
    Deletes a direct role assignment on a section of the specified Playbook.

    This is a wrapper function for the following API:
        `Section Role Assignments - Delete Section Role Assignment <https://learn.microsoft.com/rest/api/fabric/playbook/section-role-assignments/delete-section-role-assignment>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    principal_id : str | uuid.UUID
        The Microsoft Entra object ID of the principal.
    section : str, default=None
        The path of the section, excluding the Playbook name (i.e. 'Onboarding/New Hires').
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
    """

    principal_id = _validate_principal_id(principal_id)

    workspace_name, playbook_name, url = _role_assignments_url(
        playbook, section, workspace, playbook_name
    )

    _base_api(
        request=_build_url(url, {"principalId": principal_id}),
        method="delete",
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The role assignment of the '{principal_id}' principal has been removed from the {_section_label(section)} "
        f"of the '{playbook_name}' Playbook within the '{workspace_name}' workspace."
    )
