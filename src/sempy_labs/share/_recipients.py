import pandas as pd
from typing import List, Optional
from uuid import UUID
from sempy._utils._log import log
from sempy_labs._helper_functions import (
    _base_api,
    _create_dataframe,
)
from sempy_labs.share._items import _build_share_recipients, _resolve_share
import sempy_labs._icons as icons

_recipient_columns = {
    "Recipient Type": "string",
    "User Principal Name": "string",
    "Email": "string",
    "Principal Id": "string",
    "Tenant Id": "string",
    "Invitation Acceptance Status": "string",
    "Added Date Time": "datetime",
    "Invitation Accepted Date Time": "datetime",
}


def _recipients_to_dataframe(recipients: list) -> pd.DataFrame:

    rows = []
    for r in recipients:
        identity = r.get("recipient") or {}
        rows.append(
            {
                "Recipient Type": identity.get("type"),
                "User Principal Name": identity.get("userPrincipalName"),
                "Email": identity.get("email"),
                "Principal Id": identity.get("principalId"),
                "Tenant Id": identity.get("tenantId"),
                "Invitation Acceptance Status": r.get("invitationAcceptanceStatus"),
                "Added Date Time": r.get("addedDateTime"),
                "Invitation Accepted Date Time": r.get("invitationAcceptedDateTime"),
            }
        )

    if not rows:
        return _create_dataframe(columns=_recipient_columns)

    df = pd.DataFrame(rows, columns=list(_recipient_columns.keys()))
    for column in ["Added Date Time", "Invitation Accepted Date Time"]:
        df[column] = pd.to_datetime(
            df[column], format="ISO8601", utc=True, errors="coerce"
        )

    return df


@log
def list_share_recipients(
    share: str | UUID, workspace: Optional[str | UUID] = None
) -> pd.DataFrame:
    """
    Shows the recipients to whom the specified share is offered, including their invitation acceptance status.

    This is a wrapper function for the following API: `Recipients - List (beta) <https://learn.microsoft.com/rest/api/fabric/share/recipients/list(beta)>`_.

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
        A pandas dataframe showing the recipients of the share.
    """

    _, _, _, share_url = _resolve_share(share, workspace)

    responses = _base_api(
        request=f"{share_url}/recipients?beta=True",
        uses_pagination=True,
        client="fabric_sp",
    )

    return _recipients_to_dataframe(
        [r for response in responses for r in response.get("value", [])]
    )


@log
def add_share_recipients(
    share: str | UUID,
    recipients: dict | List[dict],
    workspace: Optional[str | UUID] = None,
) -> pd.DataFrame:
    """
    Adds user or service principal recipients to the specified share.

    This is a wrapper function for the following API: `Recipients - Bulk Add (beta) <https://learn.microsoft.com/rest/api/fabric/share/recipients/bulk-add(beta)>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share : str | uuid.UUID
        The name or ID of the share.
    recipients : dict | List[dict]
        The recipients to add. Each recipient is a dictionary with the recipient's home 'tenantId' and either:

        * 'userPrincipalName' or 'email' for a user (i.e. {"userPrincipalName": "dana@fabrikam.com", "tenantId": "..."}).
        * 'principalId' (object ID) for a service principal (i.e. {"principalId": "...", "tenantId": "..."}).

        The recipient 'type' is inferred if omitted.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the added recipients and their invitation acceptance status.
    """

    if isinstance(recipients, dict):
        recipients = [recipients]
    payload = {"recipients": _build_share_recipients(recipients)}

    workspace_name, _, share_name, share_url = _resolve_share(share, workspace)

    result = _base_api(
        request=f"{share_url}/recipients/bulkAdd?beta=True",
        method="post",
        payload=payload,
        status_codes=[200, 202],
        lro_return_json=True,
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} {len(payload['recipients'])} recipient(s) have been added to the '{share_name}' share within the '{workspace_name}' workspace."
    )

    return _recipients_to_dataframe((result or {}).get("value", []))


@log
def remove_share_recipients(
    share: str | UUID,
    recipients: dict | List[dict],
    workspace: Optional[str | UUID] = None,
):
    """
    Withdraws the specified share from recipients.

    This is a wrapper function for the following API: `Recipients - Bulk Remove (beta) <https://learn.microsoft.com/rest/api/fabric/share/recipients/bulk-remove(beta)>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    share : str | uuid.UUID
        The name or ID of the share.
    recipients : dict | List[dict]
        The recipients to remove, identified the same way they were added (see :func:`list_share_recipients`).
        Each recipient is a dictionary with the recipient's home 'tenantId' and either 'userPrincipalName' or 'email'
        for a user, or 'principalId' for a service principal. The recipient 'type' is inferred if omitted.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    """

    if isinstance(recipients, dict):
        recipients = [recipients]
    payload = {"recipients": _build_share_recipients(recipients)}

    workspace_name, _, share_name, share_url = _resolve_share(share, workspace)

    _base_api(
        request=f"{share_url}/recipients/bulkRemove?beta=True",
        method="post",
        payload=payload,
        status_codes=[200, 202],
        lro_return_status_code=True,
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} {len(payload['recipients'])} recipient(s) have been removed from the '{share_name}' share within the '{workspace_name}' workspace."
    )
