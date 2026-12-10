import pandas as pd
from typing import Tuple
from uuid import UUID
from sempy._utils._log import log
import sempy_labs._icons as icons
from sempy_labs._helper_functions import (
    _base_api,
    _create_dataframe,
    _is_valid_uuid,
    _update_dataframe_datatypes,
)
from sempy_labs.gateway._role_assignments import _validate_option

_assignable_connection_roles = ["Owner"]
# The Group principal type is not supported by the admin connection role assignment APIs.
_assignable_principal_types = [
    "User",
    "ServicePrincipal",
    "ServicePrincipalProfile",
    "EntireTenant",
]

_connection_columns = {
    "Connection Id": "string",
    "Connection Name": "string",
    "Gateway Id": "string",
    "Connectivity Type": "string",
    "Connection Path": "string",
    "Connection Type": "string",
    "Privacy Level": "string",
    "Credential Type": "string",
    "Single Sign On Type": "string",
    "Connection Encryption": "string",
    "Skip Test Connection": "bool",
    "Created Date Time": "datetime",
    "Last Bound Date Time": "datetime",
    "Last Credential Used Date Time": "datetime",
    "My Last Bound Date Time": "datetime",
    "My Last Credential Used Date Time": "datetime",
}

_role_assignment_columns = {
    "Connection Role Assignment Id": "string",
    "Principal Id": "string",
    "Principal Name": "string",
    "Principal Type": "string",
    "Role": "string",
}


def _parse_connection(c: dict) -> dict:
    connection_details = c.get("connectionDetails") or {}
    credential_details = c.get("credentialDetails") or {}
    recency = c.get("connectionRecency") or {}

    return {
        "Connection Id": c.get("id"),
        "Connection Name": c.get("displayName"),
        "Gateway Id": c.get("gatewayId"),
        "Connectivity Type": c.get("connectivityType"),
        "Connection Path": connection_details.get("path"),
        "Connection Type": connection_details.get("type"),
        "Privacy Level": c.get("privacyLevel"),
        "Credential Type": credential_details.get("credentialType"),
        "Single Sign On Type": credential_details.get("singleSignOnType"),
        "Connection Encryption": credential_details.get("connectionEncryption"),
        "Skip Test Connection": credential_details.get("skipTestConnection"),
        "Created Date Time": recency.get("createdDateTime"),
        "Last Bound Date Time": recency.get("lastBoundDateTime"),
        "Last Credential Used Date Time": recency.get("lastCredentialUsedDateTime"),
        "My Last Bound Date Time": recency.get("myLastBoundDateTime"),
        "My Last Credential Used Date Time": recency.get(
            "myLastCredentialUsedDateTime"
        ),
    }


def _connections_dataframe(rows: list) -> pd.DataFrame:
    if not rows:
        return _create_dataframe(columns=_connection_columns)

    df = pd.DataFrame(rows, columns=list(_connection_columns.keys()))
    non_datetime_columns = {
        k: v for k, v in _connection_columns.items() if v != "datetime"
    }
    _update_dataframe_datatypes(dataframe=df, column_map=non_datetime_columns)
    # Explicit ISO8601 parsing so a row with a different precision does not break parsing of the others.
    for column, data_type in _connection_columns.items():
        if data_type == "datetime":
            df[column] = pd.to_datetime(df[column], format="ISO8601", utc=True)

    return df


def _parse_role_assignment(r: dict) -> dict:
    principal = r.get("principal") or {}

    return {
        "Connection Role Assignment Id": r.get("id"),
        "Principal Id": principal.get("id"),
        "Principal Name": principal.get("displayName"),
        "Principal Type": principal.get("type"),
        "Role": r.get("role"),
    }


def _role_assignments_dataframe(rows: list) -> pd.DataFrame:
    if not rows:
        return _create_dataframe(columns=_role_assignment_columns)

    return pd.DataFrame(rows, columns=list(_role_assignment_columns.keys()))


def _resolve_connection_name_and_id(connection: str | UUID) -> Tuple[str, UUID]:
    # An ID is used as-is so it does not depend on the (rate-limited) admin connection listing.
    if _is_valid_uuid(connection):
        return str(connection), connection

    df = list_connections()
    df_filt = df[df["Connection Name"] == connection]
    if df_filt.empty:
        raise ValueError(
            f"{icons.red_dot} The '{connection}' connection does not exist within the tenant."
        )
    # Connection names are not unique across the tenant, so picking one would be arbitrary.
    if len(df_filt) > 1:
        raise ValueError(
            f"{icons.red_dot} There are {len(df_filt)} connections named '{connection}' within the tenant. Please specify the connection ID instead."
        )

    return connection, df_filt["Connection Id"].iloc[0]


@log
def list_connections() -> pd.DataFrame:
    """
    Returns a list of connections in the tenant.

    This is a wrapper function for the following API: `Connections - List Connections <https://learn.microsoft.com/rest/api/fabric/admin/connections/list-connections>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    The API is limited to 10 requests per minute per tenant and caller identity type (each page of results counts as a request).

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the connections in the tenant.
    """

    responses = _base_api(
        request="/v1/admin/connections",
        client="fabric_sp",
        uses_pagination=True,
    )

    rows = [_parse_connection(c) for r in responses for c in r.get("value", [])]

    return _connections_dataframe(rows)


@log
def get_connection(connection: str | UUID) -> pd.DataFrame:
    """
    Returns the specified connection.

    This is a wrapper function for the following API: `Connections - Get Connection <https://learn.microsoft.com/rest/api/fabric/admin/connections/get-connection>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    connection : str | uuid.UUID
        The connection name or ID.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the details of the connection.
    """

    _, connection_id = _resolve_connection_name_and_id(connection)

    response = _base_api(
        request=f"/v1/admin/connections/{connection_id}",
        client="fabric_sp",
    )

    return _connections_dataframe([_parse_connection(response.json())])


@log
def delete_connection(connection: str | UUID):
    """
    Deletes the specified connection.

    This is a wrapper function for the following API: `Connections - Delete Connection <https://learn.microsoft.com/rest/api/fabric/admin/connections/delete-connection>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    connection : str | uuid.UUID
        The connection name or ID.
    """

    connection_name, connection_id = _resolve_connection_name_and_id(connection)

    _base_api(
        request=f"/v1/admin/connections/{connection_id}",
        client="fabric_sp",
        method="delete",
    )

    print(f"{icons.green_dot} The '{connection_name}' connection has been deleted.")


@log
def list_connection_role_assignments(connection: str | UUID) -> pd.DataFrame:
    """
    Returns a list of the role assignments for the specified connection.

    This is a wrapper function for the following API: `Connections - List Connection Role Assignments <https://learn.microsoft.com/rest/api/fabric/admin/connections/list-connection-role-assignments>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    connection : str | uuid.UUID
        The connection name or ID.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the role assignments of the connection.
    """

    _, connection_id = _resolve_connection_name_and_id(connection)

    responses = _base_api(
        request=f"/v1/admin/connections/{connection_id}/roleAssignments",
        client="fabric_sp",
        uses_pagination=True,
    )

    rows = [_parse_role_assignment(v) for r in responses for v in r.get("value", [])]

    return _role_assignments_dataframe(rows)


@log
def get_connection_role_assignment(
    connection: str | UUID, role_assignment_id: UUID
) -> pd.DataFrame:
    """
    Returns the specified role assignment for the connection.

    This is a wrapper function for the following API: `Connections - Get Connection Role Assignment <https://learn.microsoft.com/rest/api/fabric/admin/connections/get-connection-role-assignment>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    connection : str | uuid.UUID
        The connection name or ID.
    role_assignment_id : uuid.UUID
        The connection role assignment ID.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the details of the connection role assignment.
    """

    _, connection_id = _resolve_connection_name_and_id(connection)

    response = _base_api(
        request=f"/v1/admin/connections/{connection_id}/roleAssignments/{role_assignment_id}",
        client="fabric_sp",
    )

    return _role_assignments_dataframe([_parse_role_assignment(response.json())])


@log
def add_connection_role_assignment(
    connection: str | UUID,
    principal_id: UUID,
    principal_type: str = "User",
    role: str = "Owner",
):
    """
    Adds a role assignment to the specified connection.

    When assigning the 'Owner' role, the principal is initially assigned the 'PendingOwner' role. To complete the transition to 'Owner', the principal must update the connection credentials.

    This is a wrapper function for the following API: `Connections - Add Connection Role Assignment <https://learn.microsoft.com/rest/api/fabric/admin/connections/add-connection-role-assignment>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    connection : str | uuid.UUID
        The connection name or ID.
    principal_id : uuid.UUID
        The ID of the principal (user, service principal, service principal profile or tenant).
    principal_type : str, default="User"
        The `principal type <https://learn.microsoft.com/rest/api/fabric/admin/connections/add-connection-role-assignment#principaltype>`_.
        Valid options: 'User', 'ServicePrincipal', 'ServicePrincipalProfile', 'EntireTenant'. The 'Group' principal type is not supported.
    role : str, default="Owner"
        The `connection role <https://learn.microsoft.com/rest/api/fabric/admin/connections/add-connection-role-assignment#assignableadminconnectionrole>`_ to assign.
        Valid options: 'Owner'.
    """

    principal_type = _validate_option(
        principal_type, _assignable_principal_types, "principal type"
    )
    role = _validate_option(role, _assignable_connection_roles, "connection role")
    connection_name, connection_id = _resolve_connection_name_and_id(connection)

    payload = {
        "principal": {"id": str(principal_id), "type": principal_type},
        "role": role,
    }

    _base_api(
        request=f"/v1/admin/connections/{connection_id}/roleAssignments",
        client="fabric_sp",
        method="post",
        payload=payload,
        status_codes=201,
    )

    print(
        f"{icons.green_dot} The '{principal_id}' {principal_type} principal has been assigned the '{role}' role for the '{connection_name}' connection."
    )


@log
def update_connection_role_assignment(
    connection: str | UUID,
    role_assignment_id: UUID,
    role: str = "Owner",
):
    """
    Updates the principal's role assignment for the specified connection.

    This is a wrapper function for the following API: `Connections - Update Connection Role Assignment <https://learn.microsoft.com/rest/api/fabric/admin/connections/update-connection-role-assignment>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    connection : str | uuid.UUID
        The connection name or ID.
    role_assignment_id : uuid.UUID
        The connection role assignment ID.
    role : str, default="Owner"
        The `connection role <https://learn.microsoft.com/rest/api/fabric/admin/connections/update-connection-role-assignment#assignableadminconnectionrole>`_ to assign.
        Valid options: 'Owner'.
    """

    role = _validate_option(role, _assignable_connection_roles, "connection role")
    connection_name, connection_id = _resolve_connection_name_and_id(connection)

    _base_api(
        request=f"/v1/admin/connections/{connection_id}/roleAssignments/{role_assignment_id}",
        client="fabric_sp",
        method="patch",
        payload={"role": role},
    )

    print(
        f"{icons.green_dot} The '{role_assignment_id}' role assignment for the '{connection_name}' connection has been updated to the '{role}' role."
    )


@log
def delete_connection_role_assignment(connection: str | UUID, role_assignment_id: UUID):
    """
    Deletes the specified role assignment from the connection.

    This is a wrapper function for the following API: `Connections - Delete Connection Role Assignment <https://learn.microsoft.com/rest/api/fabric/admin/connections/delete-connection-role-assignment>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    connection : str | uuid.UUID
        The connection name or ID.
    role_assignment_id : uuid.UUID
        The connection role assignment ID.
    """

    connection_name, connection_id = _resolve_connection_name_and_id(connection)

    _base_api(
        request=f"/v1/admin/connections/{connection_id}/roleAssignments/{role_assignment_id}",
        client="fabric_sp",
        method="delete",
    )

    print(
        f"{icons.green_dot} The '{role_assignment_id}' role assignment has been deleted from the '{connection_name}' connection."
    )
