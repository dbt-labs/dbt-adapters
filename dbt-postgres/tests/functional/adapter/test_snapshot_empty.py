import pytest

from dbt.tests.util import run_dbt

_SOURCE_SQL = "select 1 as id, 'active' as status union all select 2 as id, 'inactive' as status"

_SNAPSHOT_SQL = """
{% snapshot snap %}
{{ config(
    target_schema=schema,
    unique_key='id',
    strategy='check',
    check_cols=['status'],
    hard_deletes=var('hard_deletes'),
) }}
select * from {{ ref('source_model') }}
{% endsnapshot %}
"""


class BaseSnapshotEmptyKeepsRecords:
    """`--empty` reads no source rows, which must not be taken to mean every row was deleted"""

    @pytest.fixture(scope="class")
    def models(self):
        return {"source_model.sql": _SOURCE_SQL}

    @pytest.fixture(scope="class")
    def snapshots(self):
        return {"snap.sql": _SNAPSHOT_SQL}

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"vars": {"hard_deletes": self.hard_deletes}}

    def test_snapshot_with_empty_keeps_records(self, project):
        query = f"select * from {project.test_schema}.snap order by id, dbt_scd_id"
        run_dbt(["build"])
        before = project.run_sql(query, fetch="all")
        assert len(before) == 2

        run_dbt(["build", "--empty"])

        assert project.run_sql(query, fetch="all") == before


class TestSnapshotEmptyInvalidate(BaseSnapshotEmptyKeepsRecords):
    hard_deletes = "invalidate"


class TestSnapshotEmptyNewRecord(BaseSnapshotEmptyKeepsRecords):
    hard_deletes = "new_record"
