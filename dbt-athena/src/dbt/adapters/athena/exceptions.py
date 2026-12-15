from dbt_common.exceptions import CompilationError, DbtRuntimeError
from typing import Optional
from mypy_boto3_athena.type_defs import AthenaErrorTypeDef


class SnapshotMigrationRequired(CompilationError):
    """Hive snapshot requires a manual operation due to backward incompatible changes."""


class S3LocationException(DbtRuntimeError):
    pass


class AthenaError(DbtRuntimeError):
    pass


class AthenaQueryCancelledError(AthenaError):
    pass


class AthenaQueryFailedError(AthenaError):
    CATEGORY_SYSTEM = 1
    CATEGORY_USER = 2
    CATEGORY_OTHER = 3

    TYPE_ICEBERG_ERROR = 233
    TYPE_ICEBERG_COMMIT_REJECTED = 1007

    ICEBERG_COMMIT_REJECTED_MESSAGE = "couldn't commit the changes to the Iceberg table"

    error_category: Optional[int]
    error_type: Optional[int]
    retryable: Optional[bool]

    def __init__(
        self,
        athena_error: AthenaErrorTypeDef,
        state_change_reason: Optional[str] = None,
    ) -> None:
        super().__init__(athena_error.get("ErrorMessage") or state_change_reason)
        self.error_category = athena_error.get("ErrorCategory", None)
        self.error_type = athena_error.get("ErrorType", None)
        self.retryable = athena_error.get("Retryable", None)

    @property
    def is_iceberg_commit_conflict(self) -> bool:
        """
        Whether the query failed because its commit to an Iceberg table conflicted with
        another commit. The changes of such a query were not applied, so it can be retried.
        """
        message = str(self)
        if self.error_type == self.TYPE_ICEBERG_ERROR:
            return "ICEBERG_COMMIT_ERROR" in message
        if self.error_type == self.TYPE_ICEBERG_COMMIT_REJECTED:
            return self.ICEBERG_COMMIT_REJECTED_MESSAGE in message
        return False


# Legacy version of AthenaQueryCancelledError
class CancelledQueryException(AthenaQueryCancelledError):
    pass
