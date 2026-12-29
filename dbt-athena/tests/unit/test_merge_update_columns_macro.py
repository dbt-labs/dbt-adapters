from types import SimpleNamespace
from unittest import mock

import jinja2
import pytest

COLUMNS = [SimpleNamespace(column=name) for name in ("msg", "color")]


class _Return(Exception):
    def __init__(self, value):
        self.value = value


def _raise_return(value):
    raise _Return(value)


def _get_merge_update_columns(merge_update_columns, merge_exclude_columns):
    env = jinja2.Environment(
        loader=jinja2.FileSystemLoader(
            "src/dbt/include/athena/macros/materializations/models/incremental"
        ),
        extensions=["jinja2.ext.do"],
    )
    exceptions = mock.Mock()
    exceptions.raise_compiler_error.side_effect = ValueError
    macros = env.get_template("merge.sql").make_module(
        {"return": _raise_return, "exceptions": exceptions}
    )
    try:
        macros.get_merge_update_columns(merge_update_columns, merge_exclude_columns, COLUMNS)
    except _Return as result:
        return [column.column for column in result.value]


@pytest.mark.parametrize(
    "merge_update_columns,merge_exclude_columns,expected",
    [
        (None, None, ["msg", "color"]),
        (["MSG"], None, ["msg"]),
        ([], None, []),
        (None, ["msg"], ["color"]),
        (None, [], ["msg", "color"]),
    ],
)
def test_get_merge_update_columns(merge_update_columns, merge_exclude_columns, expected):
    assert _get_merge_update_columns(merge_update_columns, merge_exclude_columns) == expected


@pytest.mark.parametrize("merge_update_columns", [["msg"], []])
def test_update_and_exclude_columns_raises(merge_update_columns):
    with pytest.raises(ValueError):
        _get_merge_update_columns(merge_update_columns, ["color"])
