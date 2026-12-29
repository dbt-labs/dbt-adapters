import pytest

from dbt.tests.util import run_dbt

_MODEL = """
{{{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    {config}
) }}}}

{{% if not is_incremental() %}}
select 1 as id, 'hello' as msg, 'blue' as color
union all
select 2 as id, 'goodbye' as msg, 'red' as color
{{% else %}}
select 1 as id, 'hey' as msg, 'green' as color
union all
select 3 as id, 'anyway' as msg, 'purple' as color
{{% endif %}}
"""


class TestMergeUpdateColumns:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "default.sql": _MODEL.format(config=""),
            "update_one.sql": _MODEL.format(config="merge_update_columns=['msg']"),
            "update_none.sql": _MODEL.format(config="merge_update_columns=[]"),
            "exclude_none.sql": _MODEL.format(config="merge_exclude_columns=[]"),
            "exclude_all.sql": _MODEL.format(
                config="merge_exclude_columns=['id', 'msg', 'color']"
            ),
        }

    @pytest.fixture(scope="class", autouse=True)
    def run_twice(self, project):
        assert len(run_dbt(["run"])) == 5
        # a model that fails here is reported by the test that reads its table
        run_dbt(["run"], expect_pass=None)

    @pytest.mark.parametrize(
        "model,expected_matched_row",
        [
            ("default", (1, "hey", "green")),
            ("update_one", (1, "hey", "blue")),
            ("update_none", (1, "hello", "blue")),
            ("exclude_none", (1, "hey", "green")),
            ("exclude_all", (1, "hello", "blue")),
        ],
    )
    def test_matched_rows(self, project, model, expected_matched_row):
        rows = project.run_sql(
            f"select id, msg, color from {{schema}}.{model} order by id", fetch="all"
        )
        assert rows == [expected_matched_row, (2, "goodbye", "red"), (3, "anyway", "purple")]


class TestMergeUpdateAndExcludeColumns:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "update_none_and_exclude.sql": _MODEL.format(
                config="merge_update_columns=[], merge_exclude_columns=['msg']"
            )
        }

    def test_raises(self, project):
        run_dbt(["run"])
        results = run_dbt(["run"], expect_pass=False)
        assert "Please update model to use only one config" in results[0].message
