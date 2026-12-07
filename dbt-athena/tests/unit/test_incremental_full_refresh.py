from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import jinja2
import pytest


MACRO_PATH = (
    Path(__file__).resolve().parents[2]
    / "src/dbt/include/athena/macros/"
    / "materializations/models/incremental/incremental.sql"
)


def _render_full_refresh(s3_data_naming, external_location):

    settings = {
        "s3_data_naming": s3_data_naming,
        "incremental_strategy": "merge",
    }

    if external_location != "unset":
        settings["external_location"] = external_location

    target_relation = SimpleNamespace(
        identifier="customers",
        schema="dev",
        database="awsdatacatalog",
        is_view=False,
    )

    target_relation.incorporate = lambda **kwargs: target_relation

    adapter = Mock()
    adapter.get_relation.return_value = None
    adapter.is_s3_tables_database.return_value = False

    rename_relation = Mock()
    drop_relation = Mock(return_value="")
    safe_create_table_as = Mock(return_value="success")

    env = jinja2.Environment(extensions=["jinja2.ext.do"])

    env.filters.update(
        as_number=int,
        as_bool=bool,
    )

    source = MACRO_PATH.read_text().strip().splitlines()

    template = env.from_string("\n".join(source[1:-1]))

    template.render(
        config=SimpleNamespace(get=lambda key, default=None: settings.get(key, default)),
        target=SimpleNamespace(s3_data_naming="schema_table_unique"),
        this=target_relation,
        schema="dev",
        database="awsdatacatalog",
        model={"language": "sql"},
        compiled_code="select 1",
        resolve_table_type=lambda: "iceberg",
        validate_get_incremental_strategy=(lambda strategy, table_type: strategy),
        incremental_validate_on_schema_change=(lambda value, default: default),
        load_relation=lambda relation: target_relation,
        make_temp_relation=lambda relation, suffix, **kwargs: (
            SimpleNamespace(identifier=relation.identifier + suffix)
        ),
        api=SimpleNamespace(Relation=SimpleNamespace(create=SimpleNamespace)),
        adapter=adapter,
        should_full_refresh=lambda: True,
        pre_hooks=[],
        post_hooks=[],
        run_hooks=lambda *args, **kwargs: "",
        safe_create_table_as=safe_create_table_as,
        drop_relation=drop_relation,
        rename_relation=rename_relation,
        statement=lambda *args, caller, **kwargs: caller(),
        persist_docs=lambda *args: "",
        **{"return": lambda value: ""},
    )

    return rename_relation, safe_create_table_as, drop_relation


def test_full_refresh_uses_high_availability():
    rename, create, drop = _render_full_refresh(
        s3_data_naming="schema_table_unique",
        external_location="unset",
    )

    assert rename.call_count == 2


@pytest.mark.parametrize(
    "s3_data_naming, expected_ha",
    [
        ("unique", True),
        ("table", False),
        ("table_unique", True),
        ("schema_table", False),
        ("schema_table_unique", True),
    ],
)
@pytest.mark.parametrize(
    "external_location",
    [
        "unset",
        None,
        "s3://bucket/dev/customers",
    ],
)
def test_iceberg_full_refresh(
    s3_data_naming,
    expected_ha,
    external_location,
):
    if external_location not in ("unset", None):
        expected_ha = False

    rename_relation, create_table, drop_relation = _render_full_refresh(
        s3_data_naming,
        external_location,
    )

    assert rename_relation.call_count == (2 if expected_ha else 0)
