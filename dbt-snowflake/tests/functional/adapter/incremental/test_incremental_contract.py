import pytest
from dbt.tests.util import run_dbt


@pytest.mark.parametrize("enforced, expected_width", [(True, 3), (False, 4)], scope="class")
class TestIncrementalContract:
    @pytest.fixture(scope="class")
    def models(self, enforced):
        return {
            "codes.sql": """
                {{ config(materialized='incremental', incremental_strategy='append') }}
                select 'ABC'::varchar({{ 4 if is_incremental() else 3 }}) as code
            """,
            "schema.yml": f"""
version: 2
models:
  - name: codes
    config:
      contract:
        enforced: {str(enforced).lower()}
      on_schema_change: append_new_columns
    columns:
      - name: code
        data_type: varchar(3)
""",
        }

    def test_incremental_column_width(self, project, expected_width):
        run_dbt(["run", "--full-refresh"])
        run_dbt(["run"])
        table = f"{project.database}.{project.test_schema}.codes"
        column = project.run_sql(f"describe table {table}", fetch="one")
        assert column[1].upper() == f"VARCHAR({expected_width})"
        assert project.run_sql(f"select count(*) from {table}", fetch="one")[0] == 2
