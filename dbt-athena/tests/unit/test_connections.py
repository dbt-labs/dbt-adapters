import datetime
from decimal import Decimal
from datetime import timezone
from zoneinfo import ZoneInfo
import math
from ipaddress import ip_address
from unittest import mock
from uuid import UUID
import dataclasses

from botocore.exceptions import ClientError
import pytest

from dbt_common.exceptions import ConnectionError

from dbt.adapters.athena.connections import (
    AthenaConnection,
    AthenaCredentials,
    AthenaCursor,
    AthenaError,
    AthenaQueryCancelledError,
    AthenaQueryFailedError,
)

from .constants import ATHENA_WORKGROUP, AWS_REGION


class TestAthenaCredentials:
    @pytest.fixture
    def credentials(self):
        return AthenaCredentials(
            database="my_database",
            schema="my_schema",
            region_name=AWS_REGION,
        )

    def test_effective_num_retries_returns_num_boto3_retries(self, credentials):
        credentials.num_boto3_retries = 5
        assert credentials.effective_num_retries == 5

    def test_effective_num_retries_returns_num_retries_when_num_boto3_retries_is_not_set(
        self, credentials
    ):
        credentials.num_retries = 9
        assert credentials.effective_num_retries == 9

    def test_unique_field_varies_with_staging_dir(self, credentials):
        credentials.s3_staging_dir = "s3://test-bucket/staging-location-1"
        unique1 = credentials.unique_field
        credentials.s3_staging_dir = "s3://test-bucket/staging-location-2"
        unique2 = credentials.unique_field
        assert unique1 != unique2

    def test_unique_field_uses_data_dir_when_staging_dir_is_not_set(self, credentials):
        credentials.s3_data_dir = "s3://test-bucket/data-location-1"
        unique1 = credentials.unique_field
        credentials.s3_data_dir = "s3://test-bucket/data-location-2"
        unique2 = credentials.unique_field
        assert unique1 != unique2

    def test_unique_field_uses_work_group_when_staging_and_data_dir_are_not_set(self, credentials):
        credentials.work_group = "wg1"
        unique1 = credentials.unique_field
        credentials.work_group = "wg2"
        unique2 = credentials.unique_field
        assert unique1 != unique2

    def test_unique_field_is_same_when_none_of_staging_dir_data_dir_or_work_group_is_set(
        self, credentials
    ):
        unique1 = credentials.unique_field
        unique2 = credentials.unique_field
        assert unique1 == unique2

    # Secrets must never be surfaced through connection_info (e.g. by `dbt debug`).
    SENSITIVE_FIELDS = {"aws_secret_access_key", "aws_session_token"}

    def test_connection_info_returns_all_non_sensitive_properties(self, credentials):
        connection_info_keys = set([key for (key, _) in credentials.connection_info()])
        class_field_names = set([field.name for field in dataclasses.fields(AthenaCredentials)])
        assert connection_info_keys == class_field_names - self.SENSITIVE_FIELDS

    def test_connection_info_excludes_sensitive_properties(self, credentials):
        credentials.aws_secret_access_key = "super-secret"
        credentials.aws_session_token = "super-secret-token"
        connection_info_keys = set([key for (key, _) in credentials.connection_info()])
        assert not (connection_info_keys & self.SENSITIVE_FIELDS)


class TestAthenaConnection:
    @pytest.fixture
    def credentials(self):
        credentials = AthenaCredentials(
            database="my_database",
            schema="my_schema",
            s3_staging_dir="s3://test-bucket/staging-location",
            region_name=AWS_REGION,
            work_group=ATHENA_WORKGROUP,
        )
        return credentials

    @pytest.fixture
    def athena_client(self):
        client = mock.Mock()
        client.start_query_execution = mock.Mock(
            return_value={"QueryExecutionId": "query-execution-id"}
        )
        client.get_query_execution = mock.Mock(return_value=STATE_EVENT_SUCCEEDED)
        return client

    @pytest.fixture
    def session_factory(self, athena_client):
        session = mock.Mock()
        session.client = mock.Mock(return_value=athena_client)
        return mock.Mock(return_value=session)

    @pytest.fixture
    def config_factory(self):
        config = mock.Mock()
        return mock.Mock(return_value=config)

    def test_connect_creates_athena_client(self, credentials, session_factory, config_factory):
        connection = AthenaConnection(credentials, boto_session_factory=session_factory)
        connection.connect(boto_config_factory=config_factory)
        session_factory.assert_called_once_with(connection)
        session = session_factory()
        session.client.assert_called_once_with(
            "athena", region_name=AWS_REGION, config=config_factory()
        )

    def test_connect_creates_athena_client_with_endpoint(
        self, credentials, session_factory, config_factory
    ):
        credentials.endpoint_url = "athena.ab-fake-9.amazonaws.none"
        connection = AthenaConnection(credentials, boto_session_factory=session_factory)
        connection.connect(boto_config_factory=config_factory)
        session_factory.assert_called_once_with(connection)
        session = session_factory()
        session.client.assert_called_once_with(
            "athena",
            region_name=AWS_REGION,
            config=config_factory(),
            endpoint_url="athena.ab-fake-9.amazonaws.none",
        )

    def test_connect_returns_self(self, credentials, session_factory, config_factory):
        connection = AthenaConnection(credentials, boto_session_factory=session_factory)
        connection.connect(boto_config_factory=config_factory)
        session_factory.assert_called_once_with(connection)
        assert connection is connection.connect()

    @pytest.fixture
    def connection(self, credentials, session_factory, config_factory):
        connection = AthenaConnection(credentials, boto_session_factory=session_factory)
        return connection.connect(boto_config_factory=config_factory)

    def test_cursor_returns_cursor(self, connection, athena_client):
        cursor = connection.cursor()
        cursor.execute("SELECT NOW()")
        athena_client.start_query_execution.assert_called_once()

    def test_cursor_raises_when_not_connected(self, credentials, session_factory):
        connection = AthenaConnection(credentials, boto_session_factory=session_factory)
        with pytest.raises(ConnectionError):
            connection.cursor()

    def test_cancel_tells_the_cursor_to_cancel(self, connection):
        cursor = connection.cursor()
        cursor.cancel = mock.MagicMock()
        connection.cancel()
        cursor.cancel.assert_called_once()


STATE_EVENT_QUEUED = {"QueryExecution": {"Status": {"State": "QUEUED"}}}
STATE_EVENT_RUNNING = {"QueryExecution": {"Status": {"State": "RUNNING"}}}
STATE_EVENT_SUCCEEDED = {
    "QueryExecution": {
        "Status": {"State": "SUCCEEDED"},
        "Statistics": {"DataScannedInBytes": 123},
        "StatementType": "DML",
        "SubstatementType": "SELECT",
    }
}
STATE_EVENT_CANCELLED = {
    "QueryExecution": {
        "Status": {"State": "CANCELLED", "StateChangeReason": "Query was cancelled!"}
    }
}
STATE_EVENT_GENERIC_ERROR = {
    "QueryExecution": {
        "Status": {
            "State": "FAILED",
            "AthenaError": {
                "ErrorMessage": "Query failed!",
                "ErrorCategory": 2,
                "ErrorType": 9999,
                "Retryable": True,
            },
        }
    }
}
STATE_EVENT_ICEBERG_COMMIT_ERROR = {
    "QueryExecution": {
        "Status": {
            "State": "FAILED",
            "AthenaError": {
                "ErrorMessage": "ICEBERG_COMMIT_ERROR: could not commit",
                "ErrorCategory": AthenaQueryFailedError.CATEGORY_USER,
                "ErrorType": AthenaQueryFailedError.TYPE_ICEBERG_ERROR,
                "Retryable": False,
            },
        }
    }
}
STATE_EVENT_DUCKDB_ICEBERG_COMMIT_ERROR = {
    "QueryExecution": {
        "Status": {
            "State": "FAILED",
            "AthenaError": {
                "ErrorMessage": (
                    "Athena couldn't commit the changes to the Iceberg table because the AWS Glue "
                    "Data Catalog rejected the request."
                ),
                "ErrorCategory": AthenaQueryFailedError.CATEGORY_USER,
                "ErrorType": AthenaQueryFailedError.TYPE_ICEBERG_COMMIT_REJECTED,
                "Retryable": False,
            },
        }
    }
}
STATE_EVENT_OTHER_ERROR_WITH_ICEBERG_ERROR_TYPE = {
    "QueryExecution": {
        "Status": {
            "State": "FAILED",
            "AthenaError": {
                "ErrorMessage": "Some other error",
                "ErrorCategory": AthenaQueryFailedError.CATEGORY_USER,
                "ErrorType": AthenaQueryFailedError.TYPE_ICEBERG_COMMIT_REJECTED,
                "Retryable": False,
            },
        }
    }
}
STATE_EVENT_ERROR_WITHOUT_MESSAGE = {
    "QueryExecution": {
        "Status": {
            "State": "FAILED",
            "StateChangeReason": "TOO_MANY_OPEN_PARTITIONS: limit exceeded",
            "AthenaError": {
                "ErrorCategory": AthenaQueryFailedError.CATEGORY_USER,
                "ErrorType": 9999,
            },
        }
    }
}


class TestAthenaCursor:
    @pytest.fixture
    def athena_client(self):
        client = mock.Mock()
        client.start_query_execution = mock.Mock(return_value={"QueryExecutionId": "1234-abcd"})
        client.stop_query_execution = mock.Mock()
        client.get_query_execution = mock.Mock(return_value=STATE_EVENT_SUCCEEDED)
        client.get_query_results = mock.Mock(
            return_value={
                "ResultSet": {
                    "Rows": [
                        {"Data": [{"VarCharValue": "dt"}, {"VarCharValue": "str"}]},
                        {"Data": [{"VarCharValue": "2024-01-01"}, {"VarCharValue": "a"}]},
                        {"Data": [{"VarCharValue": "2024-01-02"}, {"VarCharValue": "b"}]},
                    ],
                    "ResultSetMetadata": {
                        "ColumnInfo": [
                            {"Name": "dt", "Type": "date"},
                            {"Name": "str", "Type": "varchar"},
                        ],
                    },
                },
            }
        )
        return client

    @pytest.fixture
    def credentials(self):
        credentials = AthenaCredentials(
            database="my_database",
            schema="my_schema",
            s3_staging_dir="s3://test-bucket/staging-location",
            region_name=AWS_REGION,
            work_group=ATHENA_WORKGROUP,
        )
        return credentials

    @pytest.fixture
    def poll_delay(self):
        return mock.Mock()

    @pytest.fixture
    def formatter(self):
        formatter = mock.Mock()
        formatter.format = lambda *args: args[0]
        return formatter

    @pytest.fixture
    def cursor(self, athena_client, credentials, poll_delay, formatter):
        return AthenaCursor(
            athena_client,
            credentials,
            poll_delay=poll_delay,
            formatter=formatter,
            retry_interval_multiplier=0,
        )

    def test_execute_starts_query_execution(self, cursor, athena_client):
        cursor.execute("SELECT NOW()")
        athena_client.start_query_execution.assert_called_once_with(
            QueryString="SELECT NOW()",
            WorkGroup=ATHENA_WORKGROUP,
            ResultConfiguration={
                "OutputLocation": "s3://test-bucket/staging-location",
            },
            QueryExecutionContext={
                "Catalog": "my_database",
                "Database": "my_schema",
            },
        )

    def test_execute_skips_workgroup_when_not_set(self, cursor, athena_client, credentials):
        credentials.work_group = None
        cursor.execute("SELECT NOW()")
        athena_client.start_query_execution.assert_called_once_with(
            QueryString="SELECT NOW()",
            ResultConfiguration={
                "OutputLocation": "s3://test-bucket/staging-location",
            },
            QueryExecutionContext={
                "Catalog": "my_database",
                "Database": "my_schema",
            },
        )

    def test_execute_does_not_send_result_configuration_without_output_location(
        self, athena_client, poll_delay, formatter
    ):
        credentials = AthenaCredentials(
            database="my_database",
            schema="my_schema",
            region_name=AWS_REGION,
            work_group=ATHENA_WORKGROUP,
        )
        cursor = AthenaCursor(
            athena_client,
            credentials,
            poll_delay=poll_delay,
            formatter=formatter,
            retry_interval_multiplier=0,
        )
        cursor.execute("SELECT NOW()")
        athena_client.start_query_execution.assert_called_once_with(
            QueryString="SELECT NOW()",
            WorkGroup=ATHENA_WORKGROUP,
            QueryExecutionContext={
                "Catalog": "my_database",
                "Database": "my_schema",
            },
        )

    def test_execute_formats_the_query(self, cursor, formatter, athena_client):
        formatter.format = mock.Mock(return_value="SELECT 'hello world' || '!'")
        cursor.execute("SELECT %s", ["hello world"])
        query = athena_client.start_query_execution.call_args_list[0].kwargs["QueryString"]
        formatter.format.assert_called_once_with("SELECT %s", ["hello world"])
        assert query == "SELECT 'hello world' || '!'"

    def test_execute_awaits_success(self, cursor, athena_client):
        state_sequence = [
            STATE_EVENT_QUEUED,
            STATE_EVENT_RUNNING,
            STATE_EVENT_SUCCEEDED,
        ]
        athena_client.get_query_execution = mock.Mock(side_effect=state_sequence)
        cursor.execute("SELECT NOW()")
        athena_client.get_query_execution.assert_has_calls(
            [
                mock.call(QueryExecutionId="1234-abcd"),
                mock.call(QueryExecutionId="1234-abcd"),
                mock.call(QueryExecutionId="1234-abcd"),
            ]
        )

    def test_execute_delays_between_polls(self, cursor, athena_client, poll_delay, credentials):
        state_sequence = [
            STATE_EVENT_QUEUED,
            STATE_EVENT_RUNNING,
            STATE_EVENT_RUNNING,
            STATE_EVENT_RUNNING,
            STATE_EVENT_RUNNING,
            STATE_EVENT_SUCCEEDED,
        ]
        athena_client.get_query_execution = mock.Mock(side_effect=state_sequence)
        cursor.execute("SELECT NOW()")
        non_terminal_polls = len(state_sequence) - 1
        poll_delay.assert_has_calls([mock.call(credentials.poll_interval)] * non_terminal_polls)
        assert poll_delay.call_count == non_terminal_polls

    def test_execute_does_not_delay_when_query_completes_immediately(self, cursor, poll_delay):
        cursor.execute("SELECT NOW()")
        poll_delay.assert_not_called()

    def test_data_scanned_in_bytes(self, cursor):
        assert cursor.data_scanned_in_bytes == 0
        cursor.execute("SELECT NOW()")
        assert cursor.data_scanned_in_bytes == 123

    def test_query(self, cursor):
        assert cursor.query is None
        cursor.execute("SELECT NOW()")
        assert cursor.query == "SELECT NOW()"

    def test_rowcount_fetches_the_update_count(self, cursor, athena_client):
        athena_client.get_query_results = mock.Mock(
            return_value={
                "ResultSet": {"Rows": [], "ResultSetMetadata": {"ColumnInfo": []}},
                "UpdateCount": 1234,
            }
        )
        cursor.execute("INSERT INTO my_table SELECT * FROM other_table")
        assert cursor.rowcount == 1234
        athena_client.get_query_results.assert_called_once_with(QueryExecutionId="1234-abcd")

    def test_rowcount_does_not_fetch_when_the_update_count_has_already_been_fetched(
        self, cursor, athena_client
    ):
        athena_client.get_query_results = mock.Mock(
            return_value={
                "ResultSet": {"Rows": [], "ResultSetMetadata": {"ColumnInfo": []}},
                "UpdateCount": 1234,
            }
        )
        cursor.execute("INSERT INTO my_table SELECT * FROM other_table")
        cursor.fetchall()
        assert cursor.rowcount == 1234
        assert athena_client.get_query_results.call_count == 1

    def test_rowcount_returns_negative_when_there_is_no_update_count(self, cursor):
        cursor.execute("SELECT NOW()")
        assert cursor.rowcount == -1

    def test_rowcount_returns_zero_when_the_update_count_is_zero(self, cursor, athena_client):
        athena_client.get_query_results = mock.Mock(
            return_value={
                "ResultSet": {"Rows": [], "ResultSetMetadata": {"ColumnInfo": []}},
                "UpdateCount": 0,
            }
        )
        cursor.execute("SELECT NOW()")
        assert cursor.rowcount == 0

    def test_state_returns_the_final_query_state_when_succeeded(self, cursor, athena_client):
        state_sequence = [
            STATE_EVENT_QUEUED,
            STATE_EVENT_RUNNING,
            STATE_EVENT_SUCCEEDED,
        ]
        athena_client.get_query_execution = mock.Mock(side_effect=state_sequence)
        cursor.execute("SELECT NOW()")
        assert cursor.state == AthenaCursor.STATE_SUCCEEDED

    def test_state_returns_the_final_state_when_failed(self, cursor, athena_client):
        state_sequence = [
            STATE_EVENT_QUEUED,
            STATE_EVENT_RUNNING,
            STATE_EVENT_GENERIC_ERROR,
        ]
        athena_client.get_query_execution = mock.Mock(side_effect=state_sequence)
        with pytest.raises(AthenaQueryFailedError):
            cursor.execute("SELECT NOW()")
        assert cursor.state == AthenaCursor.STATE_FAILED

    def test_state_returns_the_final_query_state_when_cancelled(self, cursor, athena_client):
        state_sequence = [
            STATE_EVENT_QUEUED,
            STATE_EVENT_RUNNING,
            STATE_EVENT_CANCELLED,
        ]
        athena_client.get_query_execution = mock.Mock(side_effect=state_sequence)
        with pytest.raises(AthenaQueryCancelledError):
            cursor.execute("SELECT NOW()")
        assert cursor.state == AthenaCursor.STATE_CANCELLED

    def test_execute_awaits_failure_and_raises(self, cursor, athena_client):
        state_sequence = [
            STATE_EVENT_QUEUED,
            STATE_EVENT_RUNNING,
            STATE_EVENT_GENERIC_ERROR,
        ]
        athena_client.get_query_execution = mock.Mock(side_effect=state_sequence)
        with pytest.raises(AthenaQueryFailedError) as e:
            cursor.execute("SELECT NOW()")
        assert str(e.value) == "Runtime Error\n  Query failed!"
        assert e.value.error_category == AthenaQueryFailedError.CATEGORY_USER
        assert e.value.error_type == 9999
        assert e.value.retryable is True

    def test_execute_falls_back_to_state_change_reason_when_error_message_is_empty(
        self, cursor, athena_client
    ):
        state_sequence = [
            STATE_EVENT_QUEUED,
            STATE_EVENT_RUNNING,
            STATE_EVENT_ERROR_WITHOUT_MESSAGE,
        ]
        athena_client.get_query_execution = mock.Mock(side_effect=state_sequence)
        with pytest.raises(AthenaQueryFailedError) as e:
            cursor.execute("SELECT NOW()")
        assert "TOO_MANY_OPEN_PARTITIONS: limit exceeded" in str(e.value)

    def test_execute_awaits_cancellation_and_raises(self, cursor, athena_client):
        state_sequence = [
            STATE_EVENT_QUEUED,
            STATE_EVENT_RUNNING,
            STATE_EVENT_CANCELLED,
        ]
        athena_client.get_query_execution = mock.Mock(side_effect=state_sequence)
        with pytest.raises(AthenaQueryCancelledError) as e:
            cursor.execute("SELECT NOW()")
        assert str(e.value) == "Runtime Error\n  Query was cancelled!"

    @pytest.mark.parametrize(
        "commit_error", [STATE_EVENT_ICEBERG_COMMIT_ERROR, STATE_EVENT_DUCKDB_ICEBERG_COMMIT_ERROR]
    )
    def test_execute_retries_iceberg_commit_errors(
        self, cursor, athena_client, credentials, commit_error
    ):
        state_sequence = [STATE_EVENT_QUEUED]
        state_sequence += [
            STATE_EVENT_RUNNING,
            commit_error,
        ] * credentials.num_iceberg_retries
        state_sequence += [STATE_EVENT_SUCCEEDED]
        athena_client.get_query_execution = mock.Mock(side_effect=state_sequence)
        cursor.execute("INSERT INTO time SELECT NOW()")
        assert (
            athena_client.start_query_execution.call_count == credentials.num_iceberg_retries + 1
        )

    def test_execute_fails_after_too_many_iceberg_commit_errors(
        self, cursor, athena_client, credentials
    ):
        state_sequence = [STATE_EVENT_QUEUED]
        state_sequence += [STATE_EVENT_RUNNING, STATE_EVENT_ICEBERG_COMMIT_ERROR] * (
            credentials.num_iceberg_retries + 1
        )
        athena_client.get_query_execution = mock.Mock(side_effect=state_sequence)
        with pytest.raises(AthenaQueryFailedError) as e:
            cursor.execute("INSERT INTO time SELECT NOW()")
        assert str(e.value) == "Runtime Error\n  ICEBERG_COMMIT_ERROR: could not commit"

    def test_execute_does_not_retry_other_errors_with_the_iceberg_commit_error_type(
        self, cursor, athena_client
    ):
        athena_client.get_query_execution = mock.Mock(
            side_effect=[STATE_EVENT_QUEUED, STATE_EVENT_OTHER_ERROR_WITH_ICEBERG_ERROR_TYPE]
        )
        with pytest.raises(AthenaQueryFailedError):
            cursor.execute("INSERT INTO time SELECT NOW()")
        assert athena_client.start_query_execution.call_count == 1

    API_REQUEST_ERROR_NAMES = [
        "TooManyRequestsException",
        "ThrottlingException",
        "InternalServerException",
    ]

    @pytest.mark.parametrize("exception_name", API_REQUEST_ERROR_NAMES)
    def test_execute_retries_on_api_request_errors_from_start_query_execution(
        self, cursor, athena_client, credentials, exception_name
    ):
        client_error = ClientError({"Error": {"Code": exception_name}}, "StartQueryExecution")
        result_sequence = [client_error] * credentials.num_retries
        result_sequence += [{"QueryExecutionId": "1234-abcd"}]
        athena_client.start_query_execution = mock.Mock(side_effect=result_sequence)
        cursor.execute("SELECT NOW()")
        assert athena_client.start_query_execution.call_count == credentials.num_retries + 1

    @pytest.mark.parametrize("exception_name", API_REQUEST_ERROR_NAMES)
    def test_execute_fails_on_too_many_api_request_errors_from_start_query_execution(
        self, cursor, athena_client, credentials, exception_name
    ):
        client_error = ClientError({"Error": {"Code": exception_name}}, "StartQueryExecution")
        result_sequence = [client_error] * (credentials.num_retries + 1)
        athena_client.start_query_execution = mock.Mock(side_effect=result_sequence)
        with pytest.raises(Exception) as e:
            cursor.execute("SELECT NOW()")
        assert exception_name in str(e.value)

    @pytest.mark.parametrize("exception_name", API_REQUEST_ERROR_NAMES)
    def test_execute_ignores_api_request_errors_from_get_query_execution(
        self, cursor, athena_client, credentials, exception_name
    ):
        client_error = ClientError({"Error": {"Code": exception_name}}, "GetQueryExecution")
        state_sequence = [STATE_EVENT_QUEUED]
        state_sequence += [client_error] * 3
        state_sequence += [STATE_EVENT_RUNNING]
        state_sequence += [client_error] * 2
        state_sequence += [STATE_EVENT_SUCCEEDED]
        athena_client.get_query_execution = mock.Mock(side_effect=state_sequence)
        cursor.execute("SELECT NOW()")
        assert athena_client.get_query_execution.call_count == len(state_sequence)

    def test_execute_fails_on_invalid_request_error(self, cursor, athena_client):
        client_error = ClientError(
            {"Error": {"Code": "InvalidRequestException"}}, "StartQueryExecution"
        )
        athena_client.start_query_execution = mock.Mock(side_effect=client_error)
        with pytest.raises(Exception) as e:
            cursor.execute("SELECT NOW()")
        assert "InvalidRequestException" in str(e.value)

    def test_cancel(self, cursor, athena_client):
        cursor.execute("SELECT NOW()")
        cursor.cancel()
        athena_client.stop_query_execution.assert_called_once_with(QueryExecutionId="1234-abcd")

    def test_cancel_before_execute(self, cursor, athena_client):
        cursor.cancel()
        athena_client.stop_query_execution.assert_not_called()

    def test_description_loads_column_metadata(self, cursor, athena_client):
        cursor.execute("SELECT * FROM table")
        assert cursor.description == [
            ("dt", "date", None, None, None, None, None),
            ("str", "varchar", None, None, None, None, None),
        ]
        athena_client.get_query_results.assert_called_once_with(QueryExecutionId="1234-abcd")

    def test_description_does_not_load_column_metadata_when_already_loaded_by_fetch(
        self, cursor, athena_client
    ):
        cursor.execute("SELECT * FROM table")
        list(cursor.fetchall())
        assert cursor.description == [
            ("dt", "date", None, None, None, None, None),
            ("str", "varchar", None, None, None, None, None),
        ]
        assert athena_client.get_query_results.call_count == 1

    def test_description_does_not_load_column_metadata_when_already_loaded_by_a_previous_call(
        self, cursor, athena_client
    ):
        cursor.execute("SELECT * FROM table")
        assert cursor.description is not None
        assert cursor.description is not None
        assert athena_client.get_query_results.call_count == 1

    def test_description_returns_none_on_failure(self, cursor, athena_client):
        athena_client.get_query_execution = mock.Mock(return_value=STATE_EVENT_GENERIC_ERROR)
        with pytest.raises(AthenaQueryFailedError):
            cursor.execute("SELECT * FROM table")
        assert cursor.description is None

    def test_fetchone_loads_one_row_and_skips_the_header_row(self, cursor, athena_client):
        cursor.execute("SELECT * FROM table")
        row = cursor.fetchone()
        assert row == (datetime.date(2024, 1, 1), "a")

    def _create_page(self, athena_client, column_info, rows, include_header=True, next_token=None):
        formatted_rows = [
            {"Data": [({"VarCharValue": v} if v is not None else {}) for v in row]} for row in rows
        ]
        if include_header:
            header = [{"Data": [{"VarCharValue": name} for (name, _) in column_info]}]
            formatted_rows.insert(0, header)
        response = {
            "ResultSet": {
                "Rows": formatted_rows,
                "ResultSetMetadata": {
                    "ColumnInfo": [{"Name": name, "Type": type} for (name, type) in column_info],
                },
            },
        }
        if next_token is not None:
            response["NextToken"] = next_token
        return response

    DDL_AND_UTILITY_QUERIES = [
        ["UTILITY", "SHOW_COLUMNS", "SHOW COLUMNS IN some_table"],
        ["UTILITY", "DESCRIBE_TABLE", "DESCRIBE some_table"],
        ["DDL", "ALTER_TABLE_ADD_COLUMNS", "ALTER TABLE some_table ADD COLUMNS (col99 string)"],
        ["DML", "EXPLAIN", "EXPLAIN SELECT 1"],
    ]

    def _utility_query_execution(self, statement_type, statement_subtype):
        return mock.Mock(
            return_value={
                "QueryExecution": {
                    "Status": {"State": "SUCCEEDED"},
                    "Statistics": {"DataScannedInBytes": 0},
                    "StatementType": statement_type,
                    "SubstatementType": statement_subtype,
                }
            }
        )

    def test_fetchone_returns_none_when_no_rows(self, cursor, athena_client):
        page = self._create_page(athena_client, [("_", "string")], [], include_header=True)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        row = cursor.fetchone()
        assert row is None

    @pytest.mark.parametrize("query", DDL_AND_UTILITY_QUERIES)
    def test_fetchone_does_not_skip_the_first_row_of_utility_query_results(
        self, cursor, athena_client, query
    ):
        statement_type, statement_subtype, query_string = query
        data = [[f"row{n}"] for n in range(3)]
        page = self._create_page(athena_client, [("_", "string")], data, include_header=False)
        athena_client.get_query_execution = self._utility_query_execution(
            statement_type, statement_subtype
        )
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute(query_string)
        row = cursor.fetchone()
        assert row == ("row0",)

    @pytest.mark.parametrize("query", DDL_AND_UTILITY_QUERIES)
    def test_fetch_returns_rows_of_plain_text_results_without_column_info(
        self, cursor, athena_client, query
    ):
        statement_type, statement_subtype, query_string = query
        rows = [["Partitions not in metastore:\tt:dt=2024-01-01"], ["Repair: Added partition"]]
        page = self._create_page(athena_client, [], rows, include_header=False)
        athena_client.get_query_execution = self._utility_query_execution(
            statement_type, statement_subtype
        )
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute(query_string)
        assert cursor.fetchall() == [
            ("Partitions not in metastore:\tt:dt=2024-01-01",),
            ("Repair: Added partition",),
        ]

    def test_fetch_raises_without_column_info_for_a_non_plain_text_result(
        self, cursor, athena_client
    ):
        page = self._create_page(athena_client, [], [["a"]], include_header=True)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        with pytest.raises(AthenaError, match="No column info found"):
            cursor.fetchall()

    def test_fetchmany_loads_one_page_and_skips_the_header_row(self, cursor, athena_client):
        data = [[f"2024-01-{(n + 1):02d}", f"{n}"] for n in range(10)]
        page = self._create_page(athena_client, [("dt", "date"), ("n", "int")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = cursor.fetchmany(10)
        assert len(rows) == 10
        assert rows[0] == (datetime.date(2024, 1, 1), 0)
        assert rows[1] == (datetime.date(2024, 1, 2), 1)
        assert rows[-1] == (datetime.date(2024, 1, 10), 9)

    @pytest.mark.parametrize("query", DDL_AND_UTILITY_QUERIES)
    def test_fetchmany_does_not_skip_the_first_row_of_utility_query_results(
        self, cursor, athena_client, query
    ):
        statement_type, statement_subtype, query_string = query
        data = [[f"row{n}"] for n in range(3)]
        page = self._create_page(athena_client, [("_", "string")], data, include_header=False)
        athena_client.get_query_execution = self._utility_query_execution(
            statement_type, statement_subtype
        )
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute(query_string)
        rows = cursor.fetchmany(2)
        assert rows == [("row0",), ("row1",)]

    def test_fetchmany_loads_only_as_many_rows_as_needed(self, cursor, athena_client):
        data = [[f"2024-01-{(n + 1):02d}", f"{n}"] for n in range(10)]
        page = self._create_page(athena_client, [("dt", "date"), ("n", "int")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        cursor.fetchmany(10)
        athena_client.get_query_results.assert_called_once_with(QueryExecutionId="1234-abcd")

    def test_fetchmany_returns_fewer_rows_than_requested_when_there_are_no_more_rows(
        self, cursor, athena_client
    ):
        data = [[f"2024-01-{(n + 1):02d}", f"{n}"] for n in range(5)]
        page = self._create_page(athena_client, [("dt", "date"), ("n", "int")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = cursor.fetchmany(10)
        assert len(rows) == 5
        assert rows[0] == (datetime.date(2024, 1, 1), 0)
        assert rows[-1] == (datetime.date(2024, 1, 5), 4)

    def test_fetchmany_returns_as_many_rows_as_requested_when_there_are_more_rows(
        self, cursor, athena_client
    ):
        data = [[f"2024-01-{(n + 1):02d}", f"{n}"] for n in range(10)]
        page = self._create_page(athena_client, [("dt", "date"), ("n", "int")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = cursor.fetchmany(5)
        assert len(rows) == 5
        assert rows[0] == (datetime.date(2024, 1, 1), 0)
        assert rows[-1] == (datetime.date(2024, 1, 5), 4)

    def test_fetchmany_loads_more_pages_as_needed(self, cursor, athena_client):
        data = [[f"{n}"] for n in range(3999)]
        page1 = self._create_page(
            athena_client, [("n", "int")], data[0:999], include_header=True, next_token="p2"
        )
        page2 = self._create_page(
            athena_client, [("n", "int")], data[999:1999], include_header=False, next_token="p3"
        )
        page3 = self._create_page(
            athena_client, [("n", "int")], data[1999:2999], include_header=False, next_token="p4"
        )
        page4 = self._create_page(
            athena_client, [("n", "int")], data[2999:], include_header=False, next_token=None
        )
        athena_client.get_query_results = mock.Mock(side_effect=[page1, page2, page3, page4])
        cursor.execute("SELECT * FROM table")
        rows = cursor.fetchmany(3333)
        assert len(rows) == 3333
        assert rows[0] == (0,)
        assert rows[-1] == (3332,)
        athena_client.get_query_results.assert_has_calls(
            [
                mock.call(QueryExecutionId="1234-abcd"),
                mock.call(QueryExecutionId="1234-abcd", NextToken="p2"),
                mock.call(QueryExecutionId="1234-abcd", NextToken="p3"),
                mock.call(QueryExecutionId="1234-abcd", NextToken="p4"),
            ]
        )

    def test_fetchall_loads_more_pages_as_needed(self, cursor, athena_client):
        data = [[f"{n}"] for n in range(3999)]
        page1 = self._create_page(
            athena_client, [("n", "int")], data[0:999], include_header=True, next_token="p2"
        )
        page2 = self._create_page(
            athena_client, [("n", "int")], data[999:1999], include_header=False, next_token="p3"
        )
        page3 = self._create_page(
            athena_client, [("n", "int")], data[1999:2999], include_header=False, next_token="p4"
        )
        page4 = self._create_page(
            athena_client, [("n", "int")], data[2999:], include_header=False, next_token=None
        )
        athena_client.get_query_results = mock.Mock(side_effect=[page1, page2, page3, page4])
        cursor.execute("SELECT * FROM table")
        cursor.fetchmany(1)
        assert athena_client.get_query_results.call_count == 1
        cursor.fetchmany(1000)
        assert athena_client.get_query_results.call_count == 2
        cursor.fetchmany(1500)
        assert athena_client.get_query_results.call_count == 3
        cursor.fetchmany(500)
        assert athena_client.get_query_results.call_count == 4

    def test_fetchall_loads_one_page_and_skips_the_header_row(self, cursor, athena_client):
        data = [[f"2024-01-{(n + 1):02d}", f"{n}"] for n in range(10)]
        page = self._create_page(athena_client, [("dt", "date"), ("n", "int")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = cursor.fetchall()
        assert len(rows) == 10
        assert rows[0] == (datetime.date(2024, 1, 1), 0)
        assert rows[1] == (datetime.date(2024, 1, 2), 1)
        assert rows[9] == (datetime.date(2024, 1, 10), 9)

    @pytest.mark.parametrize("query", DDL_AND_UTILITY_QUERIES)
    def test_fetchall_does_not_skip_the_first_row_of_utility_query_results(
        self, cursor, athena_client, query
    ):
        statement_type, statement_subtype, query_string = query
        data = [[f"row{n}"] for n in range(3)]
        page = self._create_page(athena_client, [("_", "string")], data, include_header=False)
        athena_client.get_query_execution = self._utility_query_execution(
            statement_type, statement_subtype
        )
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute(query_string)
        rows = cursor.fetchall()
        assert rows == [("row0",), ("row1",), ("row2",)]

    def test_fetchall_loads_all_pages(self, cursor, athena_client):
        data = [[f"{n}"] for n in range(3999)]
        page1 = self._create_page(
            athena_client, [("n", "int")], data[0:999], include_header=True, next_token="p2"
        )
        page2 = self._create_page(
            athena_client, [("n", "int")], data[999:1999], include_header=False, next_token="p3"
        )
        page3 = self._create_page(
            athena_client, [("n", "int")], data[1999:2999], include_header=False, next_token="p4"
        )
        page4 = self._create_page(
            athena_client, [("n", "int")], data[2999:], include_header=False, next_token=None
        )
        athena_client.get_query_results = mock.Mock(side_effect=[page1, page2, page3, page4])
        cursor.execute("SELECT * FROM table")
        rows = cursor.fetchall()
        assert len(rows) == 3999
        assert rows[0] == (0,)
        assert rows[-1] == (3998,)
        athena_client.get_query_results.assert_has_calls(
            [
                mock.call(QueryExecutionId="1234-abcd"),
                mock.call(QueryExecutionId="1234-abcd", NextToken="p2"),
                mock.call(QueryExecutionId="1234-abcd", NextToken="p3"),
                mock.call(QueryExecutionId="1234-abcd", NextToken="p4"),
            ]
        )

    def test_fetchone_fetchmany_fetchall(self, cursor, athena_client):
        data = [[f"{n}"] for n in range(1500)]
        page1 = self._create_page(
            athena_client, [("n", "int")], data[0:999], include_header=True, next_token="p2"
        )
        page2 = self._create_page(
            athena_client, [("n", "int")], data[999:], include_header=False, next_token=None
        )
        athena_client.get_query_results = mock.Mock(side_effect=[page1, page2])
        cursor.execute("SELECT * FROM table")
        rows = [
            cursor.fetchone(),
            cursor.fetchone(),
            cursor.fetchone(),
        ]
        rows += cursor.fetchmany(1000)
        rows.append(cursor.fetchone())
        rows.append(cursor.fetchone())
        rows += cursor.fetchall()
        assert len(rows) == 1500
        assert rows[0] == (0,)
        assert rows[1499] == (1499,)

    def test_fetchone_fetchmany_fetchall_cannot_be_called_before_execute(self, cursor):
        with pytest.raises(AthenaError) as e:
            cursor.fetchone()
        assert "Cannot fetch from a cursor with state None" in str(e)
        with pytest.raises(AthenaError) as e:
            cursor.fetchmany(100)
        assert "Cannot fetch from a cursor with state None" in str(e)
        with pytest.raises(AthenaError) as e:
            cursor.fetchall()
        assert "Cannot fetch from a cursor with state None" in str(e)

    def test_fetchone_fetchmany_fetchall_cannot_be_called_on_failed_cursor(
        self, cursor, athena_client
    ):
        athena_client.get_query_execution = mock.Mock(
            side_effect=[STATE_EVENT_QUEUED, STATE_EVENT_GENERIC_ERROR]
        )
        with pytest.raises(AthenaError):
            cursor.execute("SELECT NOW()")
        with pytest.raises(AthenaError) as e:
            cursor.fetchone()
        assert "Cannot fetch from a cursor with state FAILED" in str(e)
        with pytest.raises(AthenaError) as e:
            cursor.fetchmany(100)
        assert "Cannot fetch from a cursor with state FAILED" in str(e)
        with pytest.raises(AthenaError) as e:
            cursor.fetchall()
        assert "Cannot fetch from a cursor with state FAILED" in str(e)

    def test_fetchone_fetchmany_fetchall_cannot_be_called_on_cancelled_cursor(
        self, cursor, athena_client
    ):
        athena_client.get_query_execution = mock.Mock(
            side_effect=[STATE_EVENT_QUEUED, STATE_EVENT_CANCELLED]
        )
        with pytest.raises(AthenaError):
            cursor.execute("SELECT NOW()")
        with pytest.raises(AthenaError) as e:
            cursor.fetchone()
        assert "Cannot fetch from a cursor with state CANCELLED" in str(e)
        with pytest.raises(AthenaError) as e:
            cursor.fetchmany(100)
        assert "Cannot fetch from a cursor with state CANCELLED" in str(e)
        with pytest.raises(AthenaError) as e:
            cursor.fetchall()
        assert "Cannot fetch from a cursor with state CANCELLED" in str(e)

    def test_fetch_converts_tinyints(self, cursor, athena_client):
        data = [
            ["-1"],
            ["1"],
            ["127"],
            ["-128"],
        ]
        page = self._create_page(athena_client, [("n", "tinyint")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows == [
            (-1,),
            (1,),
            (127,),
            (-128,),
        ]

    def test_fetch_converts_smallints(self, cursor, athena_client):
        data = [
            ["-1"],
            ["1"],
            ["32767"],
            ["-32768"],
        ]
        page = self._create_page(athena_client, [("n", "smallint")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows == [
            (-1,),
            (1,),
            (32767,),
            (-32768,),
        ]

    def test_fetch_converts_integers(self, cursor, athena_client):
        data = [
            ["-1"] * 2,
            ["1"] * 2,
            ["1234567"] * 2,
            ["2147483647"] * 2,
        ]
        page = self._create_page(athena_client, [("n", "integer"), ("n", "int")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows == [
            (-1, -1),
            (1, 1),
            (1234567, 1234567),
            (2147483647, 2147483647),
        ]

    def test_fetch_converts_big_integers(self, cursor, athena_client):
        data = [
            ["-1"],
            ["1"],
            ["1234567"],
            ["4294967296"],
            ["9223372036854775807"],
        ]
        page = self._create_page(athena_client, [("n", "bigint")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows == [
            (-1,),
            (1,),
            (1234567,),
            (4294967296,),
            (9223372036854775807,),
        ]

    def test_fetch_converts_floats(self, cursor, athena_client):
        data = [
            ["3.14", "3.141592653589793"],
            ["0.0", "-0.0"],
            ["-Infinity", "Infinity"],
            ["NaN", "NaN"],
            ["1234.5678", "123456.7890"],
        ]
        page = self._create_page(athena_client, [("n1", "float"), ("n2", "double")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows[0] == (3.14, 3.141592653589793)
        assert rows[1] == (0.0, -0.0)
        assert math.isinf(rows[2][0])
        assert math.isinf(rows[2][1])
        assert math.isnan(rows[3][0])
        assert math.isnan(rows[3][1])
        assert rows[4] == (1234.5678, 123456.7890)

    def test_fetch_converts_booleans(self, cursor, athena_client):
        data = [
            ["true"],
            ["TRUE"],
            ["false"],
            ["FALSE"],
        ]
        page = self._create_page(athena_client, [("b", "boolean")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows == [(True,), (True,), (False,), (False,)]

    def test_fetch_converts_dates(self, cursor, athena_client):
        data = [
            ["2024-01-01"],
            ["2024-02-29"],
            ["2024-07-06"],
            ["2024-12-31"],
        ]
        page = self._create_page(athena_client, [("dt", "date")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows[0] == (datetime.date(2024, 1, 1),)
        assert rows[1] == (datetime.date(2024, 2, 29),)
        assert rows[2] == (datetime.date(2024, 7, 6),)
        assert rows[3] == (datetime.date(2024, 12, 31),)

    def test_fetch_converts_timestamps(self, cursor, athena_client):
        data = [
            ["2024-01-01 10:11:12.013"],
            ["2024-02-29 23:59:59.999"],
            ["2024-07-06 00:00:00"],
            ["2024-12-31 00:00:00.001"],
        ]
        page = self._create_page(athena_client, [("ts", "timestamp")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows[0] == (datetime.datetime(2024, 1, 1, 10, 11, 12, 13000),)
        assert rows[1] == (datetime.datetime(2024, 2, 29, 23, 59, 59, 999000),)
        assert rows[2] == (datetime.datetime(2024, 7, 6, 0, 0, 0, 0),)
        assert rows[3] == (datetime.datetime(2024, 12, 31, 0, 0, 0, 1000),)

    def test_fetch_converts_timestamps_with_time_zone(self, cursor, athena_client):
        data = [
            ["2024-01-01 10:11:12.013 UTC"],
            ["2024-02-29 23:59:59 UTC"],
            ["2024-01-01 10:11:12.013 America/New_York"],
            ["2024-01-01 10:11:12.013 -00:30"],
        ]
        page = self._create_page(athena_client, [("ts", "timestamp with time zone")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows[0] == (datetime.datetime(2024, 1, 1, 10, 11, 12, 13000, tzinfo=timezone.utc),)
        assert rows[1] == (datetime.datetime(2024, 2, 29, 23, 59, 59, tzinfo=timezone.utc),)
        assert rows[2] == (
            datetime.datetime(2024, 1, 1, 10, 11, 12, 13000, tzinfo=ZoneInfo("America/New_York")),
        )
        assert rows[3] == (
            datetime.datetime(
                2024,
                1,
                1,
                10,
                11,
                12,
                13000,
                tzinfo=datetime.timezone(datetime.timedelta(minutes=-30)),
            ),
        )

    def test_fetch_converts_times(self, cursor, athena_client):
        data = [
            ["10:11:12.013"],
            ["23:59:59.999"],
            ["00:00:00"],
            ["00:00:00.001"],
        ]
        page = self._create_page(athena_client, [("t", "time")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows[0] == (datetime.time(10, 11, 12, 13000),)
        assert rows[1] == (datetime.time(23, 59, 59, 999000),)
        assert rows[2] == (datetime.time(0, 0, 0, 0),)
        assert rows[3] == (datetime.time(0, 0, 0, 1000),)

    def test_fetch_converts_times_with_time_zone(self, cursor, athena_client):
        data = [
            ["10:11:12.013 UTC"],
            ["23:59:59 UTC"],
            ["00:00:00 America/New_York"],
            ["00:00:00.001-00:30"],
            ["00:00:00.001+00:30"],
            ["00:00:00.001 -00:30"],
        ]
        page = self._create_page(athena_client, [("t", "time with time zone")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows[0] == (datetime.time(10, 11, 12, 13000, tzinfo=timezone.utc),)
        assert rows[1] == (datetime.time(23, 59, 59, tzinfo=timezone.utc),)
        assert rows[2] == (datetime.time(0, 0, 0, tzinfo=ZoneInfo("America/New_York")),)
        assert rows[3] == (
            datetime.time(
                0, 0, 0, 1000, tzinfo=datetime.timezone(datetime.timedelta(minutes=-30))
            ),
        )
        assert rows[4] == (
            datetime.time(0, 0, 0, 1000, tzinfo=datetime.timezone(datetime.timedelta(minutes=30))),
        )
        assert rows[5] == (
            datetime.time(
                0, 0, 0, 1000, tzinfo=datetime.timezone(datetime.timedelta(minutes=-30))
            ),
        )

    @pytest.mark.parametrize(
        "value,expected",
        [
            (
                "2026-12-15 09:21:53.806198+00",
                datetime.datetime(2026, 12, 15, 9, 21, 53, 806198, tzinfo=timezone.utc),
            ),
            (
                "2024-07-05 12:34:56+02",
                datetime.datetime(
                    2024, 7, 5, 12, 34, 56, tzinfo=timezone(datetime.timedelta(hours=2))
                ),
            ),
            (
                "2024-07-05 12:34:56.5-05:30",
                datetime.datetime(
                    2024,
                    7,
                    5,
                    12,
                    34,
                    56,
                    500000,
                    tzinfo=timezone(-datetime.timedelta(hours=5, minutes=30)),
                ),
            ),
        ],
    )
    def test_fetch_converts_duckdb_engine_timestamps_with_time_zone(
        self, cursor, athena_client, value, expected
    ):
        page = self._create_page(athena_client, [("ts", "TIMESTAMP WITH TIME ZONE")], [[value]])
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        assert list(cursor.fetchall()) == [(expected,)]

    @pytest.mark.parametrize(
        "value,expected",
        [
            ("12:34:56+02", datetime.time(12, 34, 56, tzinfo=timezone(datetime.timedelta(hours=2)))),
            ("12:34:56.25+00", datetime.time(12, 34, 56, 250000, tzinfo=timezone.utc)),
        ],
    )
    def test_fetch_converts_duckdb_engine_times_with_time_zone(
        self, cursor, athena_client, value, expected
    ):
        page = self._create_page(athena_client, [("t", "TIME WITH TIME ZONE")], [[value]])
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        assert list(cursor.fetchall()) == [(expected,)]

    def test_fetch_converts_varbinary(self, cursor, athena_client):
        data = [
            ["68 65 6c 6c 6f 20 77 6f 72 6c 64"],
            [""],
            ["00"],
        ]
        page = self._create_page(athena_client, [("vb", "varbinary")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows[0] == (b"hello world",)
        assert rows[1] == (b"",)
        assert rows[2] == (b"\x00",)

    def test_fetch_converts_json(self, cursor, athena_client):
        data = [
            ["[1, 2, 3]"],
            ['"hello world"'],
            ['{"a": 1, "b": {"c": [3]}}'],
        ]
        page = self._create_page(athena_client, [("j", "json")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows == [
            ([1, 2, 3],),
            ("hello world",),
            ({"a": 1, "b": {"c": [3]}},),
        ]

    def test_fetch_converts_arrays(self, cursor, athena_client):
        data = [
            ["[]"],
            ["[1, 2, 3]"],
            ["[a, b, c]"],
            ["[a, [1, 2, 3], [NULL, TRUE, FALSE], []]"],
        ]
        page = self._create_page(athena_client, [("a", "array")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows[0] == ([],)
        assert rows[1] == (["1", "2", "3"],)
        assert rows[2] == (["a", "b", "c"],)
        assert rows[3] == (["a", ["1", "2", "3"], ["NULL", "TRUE", "FALSE"], []],)

    def test_fetch_converts_rows(self, cursor, athena_client):
        data = [
            ["{}"],
            ["{a=1, b=2, c=3}"],
            ["{a=1, b={c=3}, c={}}"],
        ]
        page = self._create_page(athena_client, [("r", "row")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows[0] == ({},)
        assert rows[1] == ({"a": "1", "b": "2", "c": "3"},)
        assert rows[2] == ({"a": "1", "b": {"c": "3"}, "c": {}},)

    def test_fetch_converts_maps(self, cursor, athena_client):
        data = [
            ["{}"],
            ["{a=1, b=2, c=3}"],
            ["{a=1, b={c=3}, c={}}"],
        ]
        page = self._create_page(athena_client, [("m", "map")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows[0] == ({},)
        assert rows[1] == ({"a": "1", "b": "2", "c": "3"},)
        assert rows[2] == ({"a": "1", "b": {"c": "3"}, "c": {}},)

    def test_fetch_converts_nested_complex_types(self, cursor, athena_client):
        data = [
            ["{a=[{a=1}, {b=2}], c=[[1, 3]]}"],
            ["{a=1, b={c=[{d=[1, 2, 3]}]}}"],
        ]
        page = self._create_page(athena_client, [("m", "map")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows[0] == ({"a": [{"a": "1"}, {"b": "2"}], "c": [["1", "3"]]},)
        assert rows[1] == ({"a": "1", "b": {"c": [{"d": ["1", "2", "3"]}]}},)

    def test_fetch_converts_uuids(self, cursor, athena_client):
        data = [
            ["e50e499b-982f-4cbe-9f50-e11b1c83572e"],
            ["f3ee5fc5-69bb-4413-8f17-6352f259a881"],
        ]
        page = self._create_page(athena_client, [("u", "uuid")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows == [
            (UUID("e50e499b-982f-4cbe-9f50-e11b1c83572e"),),
            (UUID("f3ee5fc5-69bb-4413-8f17-6352f259a881"),),
        ]

    def test_fetch_converts_ipaddresses(self, cursor, athena_client):
        data = [
            ["1.1.1.1"],
            ["2001:db8::1"],
            ["192.168.0.0"],
        ]
        page = self._create_page(athena_client, [("ip", "ipaddress")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows == [
            (ip_address("1.1.1.1"),),
            (ip_address("2001:db8::1"),),
            (ip_address("192.168.0.0"),),
        ]

    def test_fetch_converts_null(self, cursor, athena_client):
        types = [
            "varchar",
            "char",
            "int",
            "bigint",
            "float",
            "double",
            "boolean",
            "date",
            "timestamp",
            "time",
        ]
        column_info = [(f"c{n}", type) for n, type in enumerate(types)]
        data = [[None for _ in types]]
        page = self._create_page(athena_client, column_info, data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows == [(None,) * len(types)]

    def test_query_id_is_the_query_execution_id(self, cursor):
        assert cursor.query_id is None
        cursor.execute("SELECT 1")
        assert cursor.query_id == "1234-abcd"

    def test_fetch_converts_decimals(self, cursor, athena_client):
        data = [["1.5"], ["-0.25"], ["12345678901234567890.123"]]
        page = self._create_page(athena_client, [("n", "decimal")], data)
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows == [
            (Decimal("1.5"),),
            (Decimal("-0.25"),),
            (Decimal("12345678901234567890.123"),),
        ]

    def test_fetch_converts_reals(self, cursor, athena_client):
        page = self._create_page(athena_client, [("n", "real")], [["1.5"]])
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        assert list(cursor.fetchall()) == [(1.5,)]

    @pytest.mark.parametrize(
        "type_name,value,expected",
        [
            ("TINYINT", "1", 1),
            ("SMALLINT", "1", 1),
            ("INTEGER", "-1", -1),
            ("BIGINT", "9223372036854775807", 9223372036854775807),
            ("HUGEINT", "170141183460469231731687303715884105727", 2**127 - 1),
            ("UTINYINT", "255", 255),
            ("USMALLINT", "65535", 65535),
            ("UINTEGER", "4294967295", 4294967295),
            ("UBIGINT", "18446744073709551615", 2**64 - 1),
            ("UHUGEINT", "1", 1),
            ("FLOAT", "1.5", 1.5),
            ("DOUBLE", "1.5", 1.5),
            ("DECIMAL(2,1)", "1.5", Decimal("1.5")),
            ("DECIMAL(38, 10)", "-12.3400000000", Decimal("-12.3400000000")),
            ("BOOLEAN", "true", True),
            ("BOOLEAN", "false", False),
            ("DATE", "2024-01-02", datetime.date(2024, 1, 2)),
            ("VARCHAR", "abc", "abc"),
        ],
    )
    def test_fetch_converts_duckdb_engine_types(
        self, cursor, athena_client, type_name, value, expected
    ):
        page = self._create_page(athena_client, [("c", type_name)], [[value]])
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        rows = list(cursor.fetchall())
        assert rows == [(expected,)]
        assert type(rows[0][0]) is type(expected)

    @pytest.mark.parametrize(
        "type_name,value",
        [
            ("DECIMAL(10,2)[]", "[1.50, 2.50]"),
            ("DECIMAL(10,2)[2]", "[1.50, 2.50]"),
            ("INTEGER[]", "[1, 2]"),
            ("VARCHAR[]", "[a, b]"),
            ("MAP(VARCHAR, INTEGER)", "{a=1}"),
            ("STRUCT(a INTEGER, b VARCHAR)", "{'a': 1, 'b': x}"),
        ],
    )
    def test_fetch_returns_duckdb_engine_nested_types_as_strings(
        self, cursor, athena_client, type_name, value
    ):
        page = self._create_page(athena_client, [("c", type_name)], [[value]])
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("SELECT * FROM table")
        assert list(cursor.fetchall()) == [(value,)]

    @pytest.mark.parametrize("query", DDL_AND_UTILITY_QUERIES)
    def test_fetch_skips_the_header_row_of_duckdb_engine_utility_query_results(
        self, cursor, athena_client, query
    ):
        statement_type, statement_subtype, query_string = query
        page = self._create_page(athena_client, [("explain_key", "VARCHAR")], [["physical_plan"]])
        query_execution = self._utility_query_execution(statement_type, statement_subtype)
        query_execution.return_value["QueryExecution"]["EngineVersion"] = {
            "SelectedEngineVersion": "DuckDB",
            "EffectiveEngineVersion": "DuckDB",
        }
        athena_client.get_query_execution = query_execution
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute(query_string)
        assert cursor.fetchall() == [("physical_plan",)]

    def test_fetch_handles_duckdb_engine_ddl_results_without_rows(self, cursor, athena_client):
        page = self._create_page(athena_client, [("Count", "BIGINT")], [])
        query_execution = self._utility_query_execution("DDL", "CREATE_VIEW")
        query_execution.return_value["QueryExecution"]["EngineVersion"] = {
            "EffectiveEngineVersion": "DuckDB",
        }
        athena_client.get_query_execution = query_execution
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("CREATE VIEW v AS SELECT 1")
        assert cursor.fetchall() == []

    def test_fetch_does_not_skip_the_first_row_of_trino_engine_utility_query_results(
        self, cursor, athena_client
    ):
        page = self._create_page(
            athena_client, [("_", "string")], [["row0"]], include_header=False
        )
        query_execution = self._utility_query_execution("UTILITY", "DESCRIBE_TABLE")
        query_execution.return_value["QueryExecution"]["EngineVersion"] = {
            "EffectiveEngineVersion": "Athena engine version 3",
        }
        athena_client.get_query_execution = query_execution
        athena_client.get_query_results = mock.Mock(return_value=page)
        cursor.execute("DESCRIBE some_table")
        assert cursor.fetchall() == [("row0",)]
