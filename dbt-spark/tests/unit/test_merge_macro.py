from types import SimpleNamespace

import jinja2
import pytest


class _Return(Exception):
    def __init__(self, value):
        self.value = value


def _raise_return(value):
    raise _Return(value)


def _load(filename, **context):
    env = jinja2.Environment(
        loader=jinja2.FileSystemLoader(
            "src/dbt/include/spark/macros/materializations/incremental"
        ),
        extensions=["jinja2.ext.do"],
    )
    return env.get_template(filename).make_module(context)


def _get_merge_update_columns(*args):
    macros = _load("column_helpers.sql", **{"return": _raise_return})
    try:
        macros.spark__get_merge_update_columns(*args)
    except _Return as result:
        return result.value


def _render(config):
    columns = [SimpleNamespace(column=c, quoted=f"`{c}`") for c in ("id", "msg")]
    macros = _load(
        "strategies.sql",
        adapter=SimpleNamespace(get_columns_in_relation=lambda _: columns),
        config=SimpleNamespace(get=lambda key, default=None: config.get(key, default)),
        get_merge_update_columns=_get_merge_update_columns,
    )
    return " ".join(macros.spark__get_merge_sql("target", "source", "id", None, None).split())


@pytest.mark.parametrize(
    "config,matched_clause",
    [
        ({}, "when matched then update set * "),
        (
            {"merge_update_columns": ["msg"]},
            "when matched then update set msg = DBT_INTERNAL_SOURCE.msg ",
        ),
        ({"merge_update_columns": []}, ""),
        ({"merge_exclude_columns": []}, "when matched then update set * "),
        ({"merge_exclude_columns": ["id", "msg"]}, ""),
    ],
)
def test_matched_clause(config, matched_clause):
    assert _render(config).endswith(
        f"on DBT_INTERNAL_SOURCE.id = DBT_INTERNAL_DEST.id {matched_clause}when not matched then insert *"
    )
