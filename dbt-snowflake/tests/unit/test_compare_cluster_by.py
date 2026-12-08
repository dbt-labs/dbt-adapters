from unittest import mock

import agate
import pytest

from dbt.adapters.snowflake.impl import SnowflakeAdapter
from dbt.adapters.snowflake.relation import SnowflakeRelation


def _fake_adapter(rows):
    show_table = agate.Table(
        [[row["name"], row["cluster_by"]] for row in rows],
        ["name", "cluster_by"],
        column_types=[agate.Text(), agate.Text()],
    )
    fake_adapter = mock.Mock()
    fake_adapter.execute.return_value = (mock.Mock(code="SUCCESS"), show_table)
    return fake_adapter


@pytest.mark.parametrize(
    "rows,cluster_by,changed",
    [
        ([{"name": "ORDERS", "cluster_by": "LINEAR(A, B)"}], "a, b", False),
        ([{"name": "ORDERS", "cluster_by": "LINEAR((a + b))"}], "(a + b)", False),
        ([{"name": "ORDERS", "cluster_by": "LINEAR(A)"}], "b", True),
        (
            [
                {"name": "ORDERS_BACKUP", "cluster_by": "LINEAR(B)"},
                {"name": "ORDERS", "cluster_by": "LINEAR(A)"},
            ],
            "a",
            False,
        ),
    ],
    ids=["same_key", "parenthesized_key", "changed_key", "like_near_miss_filtered"],
)
def test_compare_cluster_by(rows, cluster_by, changed):
    relation = SnowflakeRelation.create(database="my_db", schema="my_schema", identifier="orders")
    fake_adapter = _fake_adapter(rows)

    result = SnowflakeAdapter.compare_cluster_by(fake_adapter, relation, cluster_by)

    fake_adapter.execute.assert_called_once_with(
        "show tables like 'orders' in schema my_db.my_schema", fetch=True
    )
    assert result["changed"] is changed
