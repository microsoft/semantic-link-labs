import pytest

from sempy_labs._helper_functions import generate_embedded_filter


@pytest.mark.parametrize(
    "value",
    ["A & B", "x=<y>", "list [1] {a}", "a | b", "O''Brien != 1"],
)
def test_generate_embedded_filter_keeps_string_values(value):
    result = generate_embedded_filter(f"'My Table'[Col A] == '{value}'")

    assert result == f"My_x0020_Table/Col_x0020_A eq '{value}'"


def test_generate_embedded_filter_converts_operators():
    result = generate_embedded_filter("'T'[a] >= 1 && [b] != 2 || 'T'[c] in {'x', 'y'}")

    assert result == "T/a ge 1 and /b ne 2 or T/c in ('x', 'y')"


@pytest.mark.parametrize(
    "name, expected",
    [
        ("'Table'[Column @ Number]", "Table/Column_x0020__x0040__x0020_Number"),
        ("'Table Name'[Column+Plus]", "Table_x0020_Name/Column_x002B_Plus"),
        ("'T'[{a}]", "T/_x007B_a_x007D_"),
        (
            "'Order-Lines'[Unit Price (€)]",
            "Order_x002D_Lines/Unit_x0020_Price_x0020__x0028__x20AC__x0029_",
        ),
        ("'2TableName'[2025]", "_x0032_TableName/_x0032_025"),
        ("'Year''s Sales'[a_b]", "Year_x0027_s_x0020_Sales/a_b"),
        ("[Col A]", "/Col_x0020_A"),
        ("'T'[Status😀]", "T/Status_xD83D__xDE00_"),
        ("'T'[a-b]", "T/a_x002D_b"),
        ("'T'[a_x002D_b]", "T/a_x005F_x002D_b"),
        ("'T'[a_x002D-b]", "T/a_x005F_x002D_x002D_b"),
    ],
)
def test_generate_embedded_filter_encodes_names(name, expected):
    assert generate_embedded_filter(f"{name} == 1") == f"{expected} eq 1"
