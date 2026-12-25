from copy import deepcopy
from pathlib import Path
import re
from types import SimpleNamespace

import jinja2
import pytest

from dbt.adapters.contracts.relation import RelationType
from dbt.adapters.relation_configs.config_change import RelationConfigChangeAction

from dbt.adapters import postgres
from dbt.adapters.postgres import impl
from dbt.adapters.postgres.relation import PostgresRelation
from dbt.adapters.postgres.relation_configs import PostgresIndexConfig


def test_index_config_changes():
    index_0_old = {
        "name": "my_index_0",
        "column_names": {"column_0"},
        "unique": True,
        "method": "btree",
    }
    index_1_old = {
        "name": "my_index_1",
        "column_names": {"column_1"},
        "unique": True,
        "method": "btree",
    }
    index_2_old = {
        "name": "my_index_2",
        "column_names": {"column_2"},
        "unique": True,
        "method": "btree",
    }
    existing_indexes = frozenset(
        PostgresIndexConfig.from_dict(index) for index in [index_0_old, index_1_old, index_2_old]
    )

    index_0_new = deepcopy(index_0_old)
    index_2_new = deepcopy(index_2_old)
    index_2_new.update(method="hash")
    index_3_new = {
        "name": "my_index_3",
        "column_names": {"column_3"},
        "unique": True,
        "method": "hash",
    }
    new_indexes = frozenset(
        PostgresIndexConfig.from_dict(index) for index in [index_0_new, index_2_new, index_3_new]
    )

    relation = PostgresRelation.create(
        database="my_database",
        schema="my_schema",
        identifier="my_materialized_view",
        type=RelationType.MaterializedView,
    )

    index_changes = relation._get_index_config_changes(existing_indexes, new_indexes)

    assert isinstance(index_changes, list)
    assert len(index_changes) == len(["drop 1", "drop 2", "create 2", "create 3"])
    assert index_changes[0].action == RelationConfigChangeAction.drop
    assert index_changes[1].action == RelationConfigChangeAction.drop
    assert index_changes[2].action == RelationConfigChangeAction.create
    assert index_changes[3].action == RelationConfigChangeAction.create


def _index_sql_for_rerun(configured_columns, existing_columns):
    """SQL that creates the indexes on a rerun of an existing materialized view."""
    relation = PostgresRelation.create(
        database="my_database",
        schema="my_schema",
        identifier="my_materialized_view",
        type=RelationType.MaterializedView,
    )
    existing = []
    if existing_columns:
        existing = [
            {
                "name": "my_index",
                "column_names": existing_columns,
                "unique": False,
                "method": "btree",
            }
        ]
    relation_results = {"indexes": SimpleNamespace(rows=existing)}
    relation_config = SimpleNamespace(
        identifier="my_materialized_view",
        compiled_code="select 1",
        config={"indexes": [{"columns": configured_columns}]},
    )
    changes = relation.get_materialized_view_config_change_collection(
        relation_results, relation_config
    )
    if changes is None:
        return []

    source = (
        Path(postgres.__file__).parents[2] / "include/postgres/macros/adapters.sql"
    ).read_text()
    macro = re.search(r"{% macro postgres__get_create_index_sql.*?endmacro %}", source, re.S)
    adapter = SimpleNamespace(parse_index=impl.PostgresIndexConfig.parse)
    module = jinja2.Environment().from_string(macro.group(0), globals={"adapter": adapter}).module
    return [
        module.postgres__get_create_index_sql(relation, change.context.as_node_config)
        for change in changes.indexes
        if change.action == RelationConfigChangeAction.create
    ]


@pytest.mark.parametrize(
    "configured_column,expected",
    [
        ('"ContractID"', '("ContractID")'),
        ('"order"', '("order")'),
        ("ContractID", "(contractid)"),
    ],
)
def test_new_index_keeps_case_of_quoted_columns(configured_column, expected):
    (sql,) = _index_sql_for_rerun([configured_column], existing_columns=None)
    assert expected in sql


@pytest.mark.parametrize(
    "configured_column,existing_column",
    [('"ContractID"', "ContractID"), ('"order"', "order"), ("ContractID", "contractid")],
)
def test_existing_index_is_not_recreated(configured_column, existing_column):
    assert _index_sql_for_rerun([configured_column], existing_column) == []
