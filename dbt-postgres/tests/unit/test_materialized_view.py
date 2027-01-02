from copy import deepcopy
from types import SimpleNamespace

from dbt.adapters.contracts.relation import RelationType
from dbt.adapters.relation_configs.config_change import RelationConfigChangeAction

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


def _index_changes(configured_columns, existing_columns):
    """Compare a configured index with the index reported by `postgres__get_show_indexes_sql`"""
    relation = PostgresRelation.create(
        database="my_database",
        schema="my_schema",
        identifier="my_materialized_view",
        type=RelationType.MaterializedView,
    )
    existing_index = {
        "name": "my_index",
        "column_names": ",".join(existing_columns),
        "unique": False,
        "method": "btree",
    }
    changes = relation.get_materialized_view_config_change_collection(
        {"indexes": SimpleNamespace(rows=[existing_index])},
        SimpleNamespace(
            identifier="my_materialized_view",
            compiled_code="select 1",
            config={"indexes": [{"columns": configured_columns}]},
        ),
    )
    return changes.indexes if changes else []


def test_index_column_order_is_preserved():
    columns = [f"column_{i}" for i in reversed(range(10))]
    index = PostgresIndexConfig.from_dict(
        PostgresIndexConfig.parse_model_node({"columns": columns})
    )
    assert index.as_node_config["columns"] == columns


def test_index_column_order_change_is_detected():
    changes = _index_changes(["column_2", "column_1"], ["column_1", "column_2"])
    assert [change.action for change in changes] == [
        RelationConfigChangeAction.drop,
        RelationConfigChangeAction.create,
    ]


def test_index_with_same_column_order_is_unchanged():
    columns = ["column_3", "column_1", "column_2"]
    assert _index_changes(columns, existing_columns=columns) == []


def test_index_duplicate_columns_are_ignored():
    assert _index_changes(["column_1", "COLUMN_1"], existing_columns=["column_1"]) == []
