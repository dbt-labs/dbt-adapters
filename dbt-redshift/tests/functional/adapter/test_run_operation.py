from dbt.tests.adapter.run_operation.test_run_operation_transactions import (
    BaseRunOperationKeepsWrites,
    BaseRunOperationRollsBackOnFailure,
)


class TestRedshiftRunOperationKeepsWrites(BaseRunOperationKeepsWrites):
    pass


class TestRedshiftRunOperationRollsBackOnFailure(BaseRunOperationRollsBackOnFailure):
    pass
