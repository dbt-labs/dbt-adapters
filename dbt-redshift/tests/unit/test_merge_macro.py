from pathlib import Path
from types import SimpleNamespace

import jinja2
import pytest

MACRO_FILE = Path("src/dbt/include/redshift/macros/materializations/incremental_merge.sql")


def _render(unique_key, update_columns):
    # leave out the macros after this one, so that _update_predicates can be replaced
    source = MACRO_FILE.read_text().split("{% endmacro %}")[0] + "{% endmacro %}"
    # the macro gets the update columns first, then the insert columns
    results = [update_columns, ["id", "msg"]]
    macros = (
        jinja2.Environment(extensions=["jinja2.ext.do"])
        .from_string(source)
        .make_module(
            {
                "config": SimpleNamespace(get=lambda key, default=None: default),
                "get_merge_update_columns": lambda *args: results.pop(0),
                "_update_predicates": lambda *args: [],
            }
        )
    )
    sql = macros.redshift__get_merge_sql("target", "source", unique_key, [])
    return " ".join(sql.split())


@pytest.mark.parametrize(
    "unique_key,update_columns,expected",
    [
        ("id", ["msg"], "update set msg = DBT_INTERNAL_SOURCE.msg when not matched"),
        ("id", [], "update set id = DBT_INTERNAL_SOURCE.id when not matched"),
        (
            ["id", "day"],
            [],
            "update set id = DBT_INTERNAL_SOURCE.id, day = DBT_INTERNAL_SOURCE.day when not matched",
        ),
    ],
)
def test_merge_always_has_a_matched_clause(unique_key, update_columns, expected):
    assert f"when matched then {expected}" in _render(unique_key, update_columns)
