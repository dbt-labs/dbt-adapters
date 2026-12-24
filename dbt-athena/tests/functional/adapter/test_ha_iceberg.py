import os

import boto3
import pytest
from dbt.contracts.results import RunStatus
from dbt.tests.util import run_dbt

models__table_iceberg_naming_table_unique = """
{{ config(
        materialized='table',
        table_type='iceberg',
        s3_data_naming='table_unique'
    )
}}

select
    1 as id,
    'test 1' as name
union all
select
    2 as id,
    'test 2' as name
"""

models__table_iceberg_naming_table = """
{{ config(
        materialized='table',
        table_type='iceberg',
        s3_data_naming='table'
    )
}}

select
    1 as id,
    'test 1' as name
union all
select
    2 as id,
    'test 2' as name
"""

models__incremental_full_refresh_iceberg_naming_table_unique = """
{{ config(
        materialized='incremental',
        table_type='iceberg',
        s3_data_naming='table_unique',
        incremental_strategy='merge'
    )
}}

select
    1 as id,
    'test 1' as name
union all
select
    2 as id,
    'test 2' as name
"""


class TestTableIcebergTableUnique:
    @pytest.fixture(scope="class")
    def models(self):
        return {"table_iceberg_table_unique.sql": models__table_iceberg_naming_table_unique}

    def test__table_creation(self, project, capsys):
        relation_name = "table_iceberg_table_unique"
        model_run_result_row_count_query = (
            f"select count(*) as records from {project.test_schema}.{relation_name}"
        )

        fist_model_run = run_dbt(["run", "--select", relation_name])
        first_model_run_result = fist_model_run.results[0]
        assert first_model_run_result.status == RunStatus.Success

        first_models_records_count = project.run_sql(
            model_run_result_row_count_query, fetch="all"
        )[0][0]

        assert first_models_records_count == 2

        second_model_run = run_dbt(["run", "-d", "--select", relation_name])
        second_model_run_result = second_model_run.results[0]
        assert second_model_run_result.status == RunStatus.Success

        out, _ = capsys.readouterr()
        # in case of 2nd run we expect the target Glue table to be repointed to __ha in one
        # UpdateTable call, so the target name never disappears, and __ha to be removed from Glue
        swap_log = (
            f'Table "awsdatacatalog"."{project.test_schema}"."{relation_name}" swapped with the content of '
            f'"awsdatacatalog"."{project.test_schema}"."{relation_name}__ha"'
        )
        delete_ha_table_log = f'Deleted table from glue catalog: "awsdatacatalog"."{project.test_schema}"."{relation_name}__ha"'
        assert swap_log in out
        assert delete_ha_table_log in out
        assert f"rename to `{project.test_schema}`.`{relation_name}__bkp`" not in out

        second_models_records_count = project.run_sql(
            model_run_result_row_count_query, fetch="all"
        )[0][0]

        assert second_models_records_count == 2


# in case s3_data_naming=table for iceberg a compile error must be raised
# with this test we want to be sure that this type of behavior is not violated
class TestTableIcebergTable:
    @pytest.fixture(scope="class")
    def models(self):
        return {"table_iceberg_table.sql": models__table_iceberg_naming_table}

    def test__table_creation(self, project):
        relation_name = "table_iceberg_table"

        with pytest.raises(Exception):
            run_dbt(["run", "--select", relation_name])


class TestIncrementalIcebergFullRefresh:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "iceberg_incremental_full_refresh_table_unique.sql": models__incremental_full_refresh_iceberg_naming_table_unique
        }

    def test__table_creation(self, project, capsys):
        relation_name = "iceberg_incremental_full_refresh_table_unique"
        model_run_result_row_count_query = (
            f"select count(*) as records from {project.test_schema}.{relation_name}"
        )

        fist_model_run = run_dbt(["run", "--select", relation_name])
        first_model_run_result = fist_model_run.results[0]
        assert first_model_run_result.status == RunStatus.Success

        first_models_records_count = project.run_sql(
            model_run_result_row_count_query, fetch="all"
        )[0][0]

        assert first_models_records_count == 2

        second_model_run = run_dbt(["run", "-d", "--full-refresh", "--select", relation_name])
        second_model_run_result = second_model_run.results[0]
        assert second_model_run_result.status == RunStatus.Success

        out, _ = capsys.readouterr()
        # in case of 2nd run we expect the target Glue table to be repointed to __dbt_tmp in one
        # UpdateTable call, so the target name never disappears, and __dbt_tmp to be removed from Glue
        swap_log = (
            f'Table "awsdatacatalog"."{project.test_schema}"."{relation_name}" swapped with the content of '
            f'"awsdatacatalog"."{project.test_schema}"."{relation_name}__dbt_tmp"'
        )
        delete_tmp_table_log = f'Deleted table from glue catalog: "awsdatacatalog"."{project.test_schema}"."{relation_name}__dbt_tmp"'

        assert swap_log in out
        assert delete_tmp_table_log in out
        assert f"rename to `{project.test_schema}`.`{relation_name}__bkp`" not in out

        second_models_records_count = project.run_sql(
            model_run_result_row_count_query, fetch="all"
        )[0][0]

        assert second_models_records_count == 2


models__incremental_merge_iceberg_naming_table_unique = """
{{ config(
        materialized='incremental',
        table_type='iceberg',
        s3_data_naming='table_unique',
        incremental_strategy='merge',
        unique_key='id'
    )
}}

select
    1 as id,
    'test 1' as name
union all
select
    2 as id,
    'test 2' as name
"""


class TestIncrementalIcebergLeftoverSwappedTmp:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "iceberg_incremental_leftover_tmp.sql": models__incremental_merge_iceberg_naming_table_unique
        }

    def test__leftover_tmp_keeps_target_data(self, project):
        relation_name = "iceberg_incremental_leftover_tmp"
        row_count_query = f"select count(*) as records from {project.test_schema}.{relation_name}"

        assert run_dbt(["run", "--select", relation_name]).results[0].status == RunStatus.Success

        # a full refresh that stopped right after swap_table leaves a __dbt_tmp Glue entry
        # that points at the same data as the target
        glue = boto3.Session(
            profile_name=os.getenv("DBT_TEST_ATHENA_AWS_PROFILE_NAME") or None,
            region_name=os.getenv("DBT_TEST_ATHENA_REGION_NAME"),
        ).client("glue")
        table = glue.get_table(DatabaseName=project.test_schema, Name=relation_name)["Table"]
        glue.create_table(
            DatabaseName=project.test_schema,
            TableInput={
                "Name": f"{relation_name}__dbt_tmp",
                "StorageDescriptor": table["StorageDescriptor"],
                "TableType": table["TableType"],
                "Parameters": table["Parameters"],
            },
        )

        # the next run must remove the leftover entry without deleting the target's data
        assert run_dbt(["run", "--select", relation_name]).results[0].status == RunStatus.Success
        assert project.run_sql(row_count_query, fetch="all")[0][0] == 2
