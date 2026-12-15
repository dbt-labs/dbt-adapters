import pytest

from dbt.tests.adapter.run_operation.test_run_operation_transactions import (
    BaseRunOperationKeepsWrites,
)


@pytest.mark.skip_profile("spark_http_odbc", "databricks_cluster", "databricks_sql_endpoint")
class TestSparkRunOperationKeepsWrites(BaseRunOperationKeepsWrites):
    """Skipped on ODBC profiles: creating the probe table fails there with
    DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES, which points at the ODBC driver
    rewriting the query. Spark has no transactions, so the other profiles
    cover this.
    """
