import pytest
from jsonpath_ng.exceptions import JsonPathParserError
from jsonpath_ng.ext import parse

from sempy_labs._helper_functions import remove_json_value, set_json_value


@pytest.mark.parametrize(
    "json_path, expected",
    [
        ("$.a[1]", {"a": [1, 9, 3]}),
        ("$.a[*]", {"a": [9, 9, 9]}),
        ("$.b", {"a": [1, 2, 3], "b": 9}),
    ],
)
def test_set_json_value(json_path, expected):
    assert set_json_value({"a": [1, 2, 3]}, json_path, 9) == expected


@pytest.mark.parametrize(
    "json_path, expected",
    [
        ("$.a[0]", {"a": [2, 3]}),
        ("$.a[*]", {"a": []}),
        ("$.a[::-1]", {"a": []}),
        ("$.a[2:0:-1]", {"a": [1]}),
        ("$.a[-1]", {"a": [1, 2]}),
        ("$.a", {}),
    ],
)
def test_remove_json_value(json_path, expected):
    payload = {"a": [1, 2, 3]}

    assert remove_json_value("file.json", payload, json_path, False) == expected


def test_remove_json_value_from_nested_lists():
    payload = {"a": [[1, 2, 3], [4, 5]]}

    assert remove_json_value("file.json", payload, "$.a[*][0:2]", False) == {
        "a": [[3], []]
    }


def test_remove_json_value_removes_repeated_index_once():
    try:
        parse("$.a[0,0]")
    except JsonPathParserError:
        pytest.skip("Not supported by this jsonpath_ng version")
    payload = {"a": [1, 2, 3]}

    assert remove_json_value("file.json", payload, "$.a[0,0]", False) == {"a": [2, 3]}
