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
