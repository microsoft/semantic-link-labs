import pytest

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
        ("$.a", {}),
    ],
)
def test_remove_json_value(json_path, expected):
    payload = {"a": [1, 2, 3]}

    assert remove_json_value("file.json", payload, json_path, False) == expected
