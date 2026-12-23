import pandas as pd
from typing import Optional, Tuple
from uuid import UUID
from sempy._utils._log import log
from sempy_labs._helper_functions import (
    resolve_workspace_id,
    resolve_item_id,
    _base_api,
    _get_fabric_context_setting,
    _is_valid_uuid,
)
import sempy_labs._icons as icons

_user_preference_columns = {
    "Active": "bool",
    "Lock State": "string",
}


def _resolve_user_preference_url(
    playbook: str | UUID, workspace: Optional[str | UUID]
) -> Tuple[str, str]:
    """
    Returns the Playbook label and the URL of the caller's user preference.

    The caller may only hold a Playbook section role (no workspace or item role), so IDs are used as-is
    instead of being validated through the workspace and item APIs. Names still require access to resolve.
    """

    if workspace is None:
        workspace_id = _get_fabric_context_setting(name="trident.workspace.id")
    elif _is_valid_uuid(str(workspace)):
        workspace_id = str(workspace)
    else:
        workspace_id = resolve_workspace_id(workspace)

    playbook_id = (
        str(playbook)
        if _is_valid_uuid(str(playbook))
        else resolve_item_id(item=playbook, type="Playbook", workspace=workspace_id)
    )

    return (
        str(playbook),
        f"/v1/workspaces/{workspace_id}/playbooks/{playbook_id}/userPreference",
    )


def _user_preference_to_dataframe(response: dict) -> pd.DataFrame:

    return pd.DataFrame(
        [
            {
                "Active": bool(response.get("active")),
                "Lock State": response.get("lockState"),
            }
        ],
        columns=list(_user_preference_columns.keys()),
    )


@log
def get_user_preference(
    playbook: str | UUID,
    workspace: Optional[str | UUID] = None,
) -> pd.DataFrame:
    """
    Shows the caller's preference for the specified Playbook: whether the Playbook participates in the caller's
    Microsoft IQ agent-query context (after applying defaults and certification policy) and whether the caller can change it.

    This is a wrapper function for the following API: `User Preference - Get User Preference <https://learn.microsoft.com/rest/api/fabric/playbook/user-preference/get-user-preference>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
        Use the ID if the caller only has a role on a section of the Playbook (no workspace role), as resolving the name requires workspace access.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the caller's preference for the Playbook.
        'Lock State' is 'Unlocked' if the caller can change the preference or 'LockedByPolicy' if it is locked by policy.
    """

    _, url = _resolve_user_preference_url(playbook, workspace)

    response = _base_api(request=url, client="fabric_sp").json()

    return _user_preference_to_dataframe(response)


@log
def update_user_preference(
    playbook: str | UUID,
    active: bool,
    workspace: Optional[str | UUID] = None,
) -> pd.DataFrame:
    """
    Sets the caller's preference for the specified Playbook: whether the Playbook participates in the caller's Microsoft IQ agent-query context.

    The preference cannot be changed if it is locked by a certification policy.

    This is a wrapper function for the following API: `User Preference - Update User Preference <https://learn.microsoft.com/rest/api/fabric/playbook/user-preference/update-user-preference>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
        Use the ID if the caller only has a role on a section of the Playbook (no workspace role), as resolving the name requires workspace access.
    active : bool
        If True, includes the Playbook in the caller's agent-query context. If False, excludes it.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the caller's resolved preference for the Playbook after the change.
    """

    if not isinstance(active, bool):
        raise ValueError(
            f"{icons.red_dot} The 'active' parameter must be True or False."
        )

    playbook_label, url = _resolve_user_preference_url(playbook, workspace)

    response = _base_api(
        request=url,
        method="patch",
        payload={"active": active},
        client="fabric_sp",
    ).json()

    print(
        f"{icons.green_dot} The '{playbook_label}' Playbook is now {'included in' if response.get('active') else 'excluded from'} your agent-query context."
    )

    return _user_preference_to_dataframe(response)
