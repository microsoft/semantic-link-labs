import pandas as pd
from datetime import datetime
from typing import List, Optional
from uuid import UUID
from sempy._utils._log import log
from sempy_labs._helper_functions import (
    _base_api,
    _create_dataframe,
    _is_valid_uuid,
)
from sempy_labs.share._items import _format_expiration, _resolve_share
import sempy_labs._icons as icons

_policy_columns = {
    "Policy Id": "string",
    "Policy Type": "string",
    "Expiration Date Time": "datetime",
    "Properties": "dict",
}


def _policies_to_dataframe(policies: list) -> pd.DataFrame:

    rows = [
        {
            "Policy Id": p.get("id"),
            "Policy Type": p.get("type"),
            "Expiration Date Time": (p.get("properties") or {}).get(
                "expirationDateTime"
            ),
            "Properties": p.get("properties"),
        }
        for p in policies
    ]

    if not rows:
        return _create_dataframe(columns=_policy_columns)

    df = pd.DataFrame(rows, columns=list(_policy_columns.keys()))
    df["Expiration Date Time"] = pd.to_datetime(
        df["Expiration Date Time"], format="ISO8601", utc=True, errors="coerce"
    )

    return df


def _expiration_policy(expiration_date_time: str | datetime) -> dict:

    return {
        "type": "ShareExpiration",
        "properties": {"expirationDateTime": _format_expiration(expiration_date_time)},
    }


@log
def list_share_policies(
    share: str | UUID, workspace: Optional[str | UUID] = None
) -> pd.DataFrame:
    """
    Shows the policies governing the specified share.

    This is a wrapper function for the following API: `Policies - List (beta) <https://learn.microsoft.com/rest/api/fabric/share/policies/list(beta)>`_.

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
        A pandas dataframe showing the policies of the share.
    """

    _, _, _, share_url = _resolve_share(share, workspace)

    responses = _base_api(
        request=f"{share_url}/sharePolicies?beta=True",
        uses_pagination=True,
        client="fabric_sp",
    )

    return _policies_to_dataframe([p for r in responses for p in r.get("value", [])])


@log
def add_share_policies(
    share: str | UUID,
    expiration_date_time: Optional[str | datetime] = None,
    policies: Optional[List[dict]] = None,
    workspace: Optional[str | UUID] = None,
) -> pd.DataFrame:
    """
    Adds policies to the specified share. The service assigns an ID to each policy.

    This is a wrapper function for the following API: `Policies - Bulk Add (beta) <https://learn.microsoft.com/rest/api/fabric/share/policies/bulk-add(beta)>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share : str | uuid.UUID
        The name or ID of the share.
    expiration_date_time : str | datetime.datetime, default=None
        Adds an expiration policy: the date and time (UTC) at which the share expires, i.e. '2026-12-31T23:59:59Z'.
        Must be in the future. Datetimes without a timezone are treated as UTC.
    policies : List[dict], default=None
        Additional policies in the API format (i.e. [{"type": "ShareExpiration", "properties": {"expirationDateTime": "..."}}]).
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the added policies, including their IDs.
    """

    share_policies = list(policies or [])
    if expiration_date_time is not None:
        share_policies.insert(0, _expiration_policy(expiration_date_time))
    if not share_policies:
        raise ValueError(
            f"{icons.red_dot} Specify the 'expiration_date_time' or 'policies' parameter."
        )

    workspace_name, _, share_name, share_url = _resolve_share(share, workspace)

    result = _base_api(
        request=f"{share_url}/sharePolicies/bulkAdd?beta=True",
        method="post",
        payload={"sharePolicies": share_policies},
        status_codes=[200, 202],
        lro_return_json=True,
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} {len(share_policies)} policy(ies) have been added to the '{share_name}' share within the '{workspace_name}' workspace."
    )

    return _policies_to_dataframe((result or {}).get("value", []))


@log
def remove_share_policies(
    share: str | UUID,
    policy_ids: str | UUID | List[str | UUID],
    workspace: Optional[str | UUID] = None,
):
    """
    Removes policies from the specified share.

    This is a wrapper function for the following API: `Policies - Bulk Remove (beta) <https://learn.microsoft.com/rest/api/fabric/share/policies/bulk-remove(beta)>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share : str | uuid.UUID
        The name or ID of the share.
    policy_ids : str | uuid.UUID | List[str | uuid.UUID]
        The ID(s) of the policies to remove, as returned by :func:`list_share_policies`.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    """

    if isinstance(policy_ids, (str, UUID)):
        policy_ids = [policy_ids]
    policy_ids = [str(p) for p in policy_ids]
    invalid = [p for p in policy_ids if not _is_valid_uuid(p)]
    if not policy_ids or invalid:
        raise ValueError(
            f"{icons.red_dot} The 'policy_ids' parameter must contain one or more policy IDs (UUIDs). Invalid: {invalid}."
        )

    workspace_name, _, share_name, share_url = _resolve_share(share, workspace)

    _base_api(
        request=f"{share_url}/sharePolicies/bulkRemove?beta=True",
        method="post",
        payload={"sharePolicyIds": policy_ids},
        status_codes=[200, 202],
        lro_return_status_code=True,
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} {len(policy_ids)} policy(ies) have been removed from the '{share_name}' share within the '{workspace_name}' workspace."
    )


@log
def update_share_policy(
    share: str | UUID,
    policy_id: str | UUID,
    expiration_date_time: str | datetime,
    workspace: Optional[str | UUID] = None,
) -> pd.DataFrame:
    """
    Updates the expiration date and time of an expiration policy on the specified share.

    This is a wrapper function for the following API: `Policies - Update (beta) <https://learn.microsoft.com/rest/api/fabric/share/policies/update(beta)>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share : str | uuid.UUID
        The name or ID of the share.
    policy_id : str | uuid.UUID
        The ID of the expiration policy, as returned by :func:`list_share_policies`.
    expiration_date_time : str | datetime.datetime
        The new date and time (UTC) at which the share expires, i.e. '2027-03-31T23:59:59Z'.
        Must be in the future. Datetimes without a timezone are treated as UTC.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the updated policy.
    """

    policy_id = str(policy_id)
    if not _is_valid_uuid(policy_id):
        raise ValueError(
            f"{icons.red_dot} The 'policy_id' parameter must be a policy ID (UUID)."
        )

    workspace_name, _, share_name, share_url = _resolve_share(share, workspace)

    # The API expects the full policy, with an ID matching the one in the path.
    result = _base_api(
        request=f"{share_url}/sharePolicies/{policy_id}/update?beta=True",
        method="post",
        payload={"id": policy_id, **_expiration_policy(expiration_date_time)},
        status_codes=[200, 202],
        lro_return_json=True,
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The expiration policy of the '{share_name}' share within the '{workspace_name}' workspace has been updated."
    )

    return _policies_to_dataframe([result] if result else [])
