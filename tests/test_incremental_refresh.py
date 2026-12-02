import types

import pytest

from sempy_labs.tom._model import _add_range_filter, _polling_expression


@pytest.mark.parametrize(
    "expression, expected",
    [
        (
            'let\n    Source = Sql.Database("s", "d"),\n'
            '    #"Changed Type" = Source\nin\n    #"Changed Type"',
            'let\n    Source = Sql.Database("s", "d"),\n    #"Changed Type" = Source,\n'
            '    #"Filtered Rows IR" = Table.SelectRows(#"Changed Type", '
            "each [Order Date] >= RangeStart and [Order Date] < RangeEnd)\n"
            'in\n    #"Filtered Rows IR"',
        ),
        # A query without let ... in becomes the first step.
        (
            'Sql.Database("s", "d"){[Item="x"]}[Data]',
            'let\n    Source = Sql.Database("s", "d"){[Item="x"]}[Data],\n'
            '    #"Filtered Rows IR" = Table.SelectRows(Source, '
            "each [Order Date] >= RangeStart and [Order Date] < RangeEnd)\n"
            'in\n    #"Filtered Rows IR"',
        ),
    ],
)
def test_range_filter_is_added_as_the_last_step(expression, expected):
    assert _add_range_filter(expression, "Order Date") == expected


def test_range_filter_quotes_odd_column_names_and_avoids_step_clashes():
    text = _add_range_filter(
        'let\n    #"Filtered Rows IR" = 1\nin\n    #"Filtered Rows IR"', 'A]"b'
    )

    assert '#"Filtered Rows IR 1" = Table.SelectRows(#"Filtered Rows IR"' in text
    assert '[#"A]""b"] >= RangeStart' in text


def test_polling_expression_is_m():
    assert _polling_expression("Fact Sales", "Modified Date") == (
        'let\n    MaxModifiedDate = List.Max(#"Fact Sales"[Modified Date]),\n'
        "    accountForNull = if MaxModifiedDate = null then "
        "#datetime(1901, 01, 01, 00, 00, 00) else MaxModifiedDate\n"
        "in\n    accountForNull"
    )


def test_explorer_reads_and_applies_refresh_policies():
    from sempy_labs.semantic_model import _explorer as sx

    saved = types.SimpleNamespace(
        PolicyType="Basic",
        Mode="Hybrid",
        RollingWindowGranularity="Year",
        RollingWindowPeriods=3,
        IncrementalGranularity="Day",
        IncrementalPeriods=10,
        IncrementalPeriodsOffset=-1,
        PollingExpression="let MaxMod = List.Max(Sales[Mod]) in MaxMod",
        SourceExpression="let x = 1 in x",
    )
    node = sx._refresh_policy_node(saved)
    assert node["onlyRefreshCompleteDays"] is True
    assert (node["mode"], node["detectDataChangesColumn"]) == ("Hybrid", "Mod")

    calls = []

    class Tom:
        def __getattr__(self, name):
            return lambda **kwargs: calls.append((name, kwargs))

    policy = {
        "incrementalGranularity": "Day",
        "incrementalPeriods": 10,
        "rollingWindowGranularity": "Year",
        "rollingWindowPeriods": 5,
        "onlyRefreshCompleteDays": False,
        "detectDataChangesColumn": "",
        "column": "Date",
        "startDate": "2024-01-31",
        "endDate": "2025-01-01",
    }
    plain = types.SimpleNamespace(Name="Sales", RefreshPolicy=None)
    sx._apply_refresh_policy(Tom(), plain, policy)
    sx._apply_refresh_policy(
        Tom(), types.SimpleNamespace(Name="Sales", RefreshPolicy=saved), policy
    )
    sx._apply_refresh_policy(Tom(), plain, None)

    (add, a), (update, u), (remove, r) = calls
    assert add == "add_incremental_refresh_policy"
    assert (a["column_name"], a["start_date"], a["end_date"]) == (
        "Date",
        "01/31/2024",
        "01/01/2025",
    )
    assert a["detect_data_changes_column"] is None
    # A table with a policy keeps its filter: only the settings change.
    assert update == "update_incremental_refresh_policy" and "column_name" not in u
    assert (remove, r) == ("remove_incremental_refresh_policy", {"table_name": "Sales"})
