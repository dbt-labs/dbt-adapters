import datetime
import decimal
from datetime import date, timedelta
from multiprocessing import get_context
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from unittest import mock
from unittest.mock import MagicMock, patch

import agate
import boto3
import botocore
import pytest
from dbt_common.clients import agate_helper
from dbt_common.exceptions import ConnectionError, DbtRuntimeError
from moto import mock_aws
from moto.core import DEFAULT_ACCOUNT_ID
from mypy_boto3_glue.client import GlueClient

from dbt.adapters.athena import AthenaAdapter
from dbt.adapters.athena import Plugin as AthenaPlugin
from dbt.adapters.athena.column import AthenaColumn
from dbt.adapters.athena.connections import AthenaAdapterResponse
from dbt.adapters.athena.exceptions import S3LocationException
from dbt.adapters.athena.relation import AthenaRelation, TableType
from dbt.adapters.athena.utils import AthenaCatalogType
from dbt.adapters.contracts.connection import ConnectionState
from dbt.adapters.contracts.relation import RelationType

from .constants import (
    ATHENA_WORKGROUP,
    AWS_REGION,
    BUCKET,
    DATA_CATALOG_NAME,
    DATABASE_NAME,
    FEDERATED_QUERY_CATALOG_NAME,
    S3_STAGING_DIR,
    SHARED_DATA_CATALOG_NAME,
)
from .fixtures import seed_data
from .utils import TestAdapterConversions, config_from_parts_or_dicts, inject_adapter


class TestAthenaAdapter:
    def setup_method(self, _):
        self.config = TestAthenaAdapter._config_from_settings()
        self._adapter = None
        self.used_schemas = frozenset(
            {
                ("awsdatacatalog", "foo"),
                ("awsdatacatalog", "quux"),
                ("awsdatacatalog", "baz"),
                (SHARED_DATA_CATALOG_NAME, "foo"),
                (FEDERATED_QUERY_CATALOG_NAME, "foo"),
            }
        )

    @property
    def adapter(self):
        if self._adapter is None:
            self._adapter = AthenaAdapter(self.config, get_context("spawn"))
            inject_adapter(self._adapter, AthenaPlugin)
        return self._adapter

    @staticmethod
    def _config_from_settings(settings={}):
        project_cfg = {
            "name": "X",
            "version": "0.1",
            "profile": "test",
            "project-root": "/tmp/dbt/does-not-exist",
            "config-version": 2,
        }

        profile_cfg = {
            "outputs": {
                "test": {
                    **{
                        "type": "athena",
                        "s3_staging_dir": S3_STAGING_DIR,
                        "region_name": AWS_REGION,
                        "database": DATA_CATALOG_NAME,
                        "work_group": ATHENA_WORKGROUP,
                        "schema": DATABASE_NAME,
                    },
                    **settings,
                }
            },
            "target": "test",
        }

        return config_from_parts_or_dicts(project_cfg, profile_cfg)

    @mock.patch("dbt.adapters.athena.connections.AthenaConnection")
    def test_acquire_connection_validations(self, connection_cls):
        try:
            connection = self.adapter.acquire_connection("dummy")
        except DbtRuntimeError as e:
            pytest.fail(f"got ValidationException: {e}")
        except BaseException as e:
            pytest.fail(f"acquiring connection failed with unknown exception: {e}")

        connection_cls.assert_not_called()
        connection.handle
        connection_cls.assert_called_once()
        received_credentials = connection_cls.call_args_list[0][0][0]
        assert received_credentials == connection.credentials

    @mock.patch("dbt.adapters.athena.connections.AthenaConnection")
    def test_acquire_connection(self, connection_cls):
        connection = self.adapter.acquire_connection("dummy")

        connection_cls.assert_not_called()
        connection.handle
        assert connection.state == ConnectionState.OPEN
        assert connection.handle is not None
        connection_cls.assert_called_once()

    @mock.patch("dbt.adapters.athena.connections.AthenaConnection")
    def test_acquire_connection_exc(self, connection_cls, dbt_error_caplog):
        connection_cls.side_effect = lambda *_: (_ for _ in ()).throw(Exception("foobar"))
        connection = self.adapter.acquire_connection("dummy")
        conn_res = None
        with pytest.raises(ConnectionError) as exc:
            conn_res = connection.handle

        assert conn_res is None
        assert connection.state == ConnectionState.FAIL
        assert exc.value.__str__() == "foobar"
        assert (
            "Got an error when attempting to open a Athena connection due to foobar"
            in dbt_error_caplog.getvalue()
        )

    @pytest.mark.parametrize(
        (
            "s3_data_dir",
            "s3_data_naming",
            "s3_path_table_part",
            "s3_tmp_table_dir",
            "external_location",
            "is_temporary_table",
            "expected",
        ),
        (
            pytest.param(
                None,
                "table",
                None,
                None,
                None,
                False,
                "s3://my-bucket/test-dbt/tables/table",
                id="table naming",
            ),
            pytest.param(
                None,
                "unique",
                None,
                None,
                None,
                False,
                "s3://my-bucket/test-dbt/tables/uuid",
                id="unique naming",
            ),
            pytest.param(
                None,
                "table_unique",
                None,
                None,
                None,
                False,
                "s3://my-bucket/test-dbt/tables/table/uuid",
                id="table_unique naming",
            ),
            pytest.param(
                None,
                "schema_table",
                None,
                None,
                None,
                False,
                "s3://my-bucket/test-dbt/tables/schema/table",
                id="schema_table naming",
            ),
            pytest.param(
                None,
                "schema_table_unique",
                None,
                None,
                None,
                False,
                "s3://my-bucket/test-dbt/tables/schema/table/uuid",
                id="schema_table_unique naming",
            ),
            pytest.param(
                "s3://my-data-bucket/",
                "schema_table_unique",
                None,
                None,
                None,
                False,
                "s3://my-data-bucket/schema/table/uuid",
                id="data_dir set",
            ),
            pytest.param(
                "s3://my-data-bucket/",
                "schema_table_unique",
                None,
                None,
                "s3://path/to/external/",
                False,
                "s3://path/to/external",
                id="external_location set and not temporary",
            ),
            pytest.param(
                "s3://my-data-bucket/",
                "schema_table_unique",
                None,
                "s3://my-bucket/test-dbt-temp/",
                "s3://path/to/external/",
                True,
                "s3://my-bucket/test-dbt-temp/schema/table/uuid",
                id="s3_tmp_table_dir set, external_location set and temporary",
            ),
            pytest.param(
                "s3://my-data-bucket/",
                "schema_table_unique",
                None,
                None,
                "s3://path/to/external/",
                True,
                "s3://my-data-bucket/schema/table/uuid",
                id="s3_tmp_table_dir is empty, external_location set and temporary",
            ),
            pytest.param(
                None,
                "schema_table_unique",
                "other_table",
                None,
                None,
                False,
                "s3://my-bucket/test-dbt/tables/schema/other_table/uuid",
                id="s3_path_table_part set",
            ),
        ),
    )
    @patch("dbt.adapters.athena.impl.uuid4", return_value="uuid")
    def test_generate_s3_location(
        self,
        _,
        s3_data_dir,
        s3_data_naming,
        s3_tmp_table_dir,
        external_location,
        s3_path_table_part,
        is_temporary_table,
        expected,
    ):
        self.adapter.acquire_connection("dummy")
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema="schema",
            identifier="table",
            s3_path_table_part=s3_path_table_part,
        )
        assert expected == self.adapter.generate_s3_location(
            relation,
            s3_data_dir,
            s3_data_naming,
            s3_tmp_table_dir,
            external_location,
            is_temporary_table,
        )

    @mock_aws
    def test_get_table_location(self, dbt_debug_caplog, mock_aws_service):
        table_name = "test_table"
        self.adapter.acquire_connection("dummy")
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_table(table_name)
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=table_name,
        )
        assert (
            self.adapter.get_glue_table_location(relation)
            == "s3://test-dbt-athena/tables/test_table"
        )

    @mock_aws
    def test_get_table_location_raise_s3_location_exception(
        self, dbt_debug_caplog, mock_aws_service
    ):
        table_name = "test_table"
        self.adapter.acquire_connection("dummy")
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_table(table_name, location="")
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=table_name,
        )
        with pytest.raises(S3LocationException) as exc:
            self.adapter.get_glue_table_location(relation)
        assert exc.value.args[0] == (
            'Relation "awsdatacatalog"."test_dbt_athena"."test_table" is of type \'table\' which requires a '
            "location, but no location returned by Glue."
        )

    @mock_aws
    def test_get_table_location_for_view(self, dbt_debug_caplog, mock_aws_service):
        view_name = "view"
        self.adapter.acquire_connection("dummy")
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_view(view_name)
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=view_name,
            type=RelationType.View,
        )
        assert self.adapter.get_glue_table_location(relation) is None

    @mock_aws
    def test_get_table_location_with_failure(self, dbt_debug_caplog, mock_aws_service):
        table_name = "test_table"
        self.adapter.acquire_connection("dummy")
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=table_name,
        )
        assert self.adapter.get_glue_table_location(relation) is None
        assert (
            f"Table {relation.render()} does not exists - Ignoring" in dbt_debug_caplog.getvalue()
        )

    @mock_aws
    def test_clean_up_partitions_will_work(self, dbt_debug_caplog, mock_aws_service):
        table_name = "table"
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_table(table_name)
        mock_aws_service.add_data_in_table(table_name)
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=table_name,
        )
        self.adapter.acquire_connection("dummy")
        self.adapter.clean_up_partitions(relation, "dt < '2022-01-03'")
        log_records = dbt_debug_caplog.getvalue()
        assert (
            "Listing files for deletion: "
            "s3://test-dbt-athena/tables/table/dt=2022-01-01" in log_records
        )
        assert (
            "Listing files for deletion: "
            "s3://test-dbt-athena/tables/table/dt=2022-01-02" in log_records
        )
        s3 = boto3.client("s3", region_name=AWS_REGION)
        keys = [obj["Key"] for obj in s3.list_objects_v2(Bucket=BUCKET)["Contents"]]
        assert set(keys) == {
            "tables/table/dt=2022-01-03/data1.parquet",
            "tables/table/dt=2022-01-03/data2.parquet",
        }

    @mock_aws
    def test_clean_up_partitions_with_list_input(self, dbt_debug_caplog, mock_aws_service):
        """Test clean_up_partitions with List[str] input for backwards compatibility."""
        table_name = "table"
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_table(table_name)
        mock_aws_service.add_data_in_table(table_name)
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=table_name,
        )
        self.adapter.acquire_connection("dummy")

        # Call with a list of conditions (new API)
        self.adapter.clean_up_partitions(relation, ["dt = '2022-01-01'", "dt = '2022-01-02'"])

        log_records = dbt_debug_caplog.getvalue()
        assert (
            "Listing files for deletion: "
            "s3://test-dbt-athena/tables/table/dt=2022-01-01" in log_records
        )
        assert (
            "Listing files for deletion: "
            "s3://test-dbt-athena/tables/table/dt=2022-01-02" in log_records
        )
        s3 = boto3.client("s3", region_name=AWS_REGION)
        keys = [obj["Key"] for obj in s3.list_objects_v2(Bucket=BUCKET)["Contents"]]
        assert set(keys) == {
            "tables/table/dt=2022-01-03/data1.parquet",
            "tables/table/dt=2022-01-03/data2.parquet",
        }

    @mock_aws
    def test_clean_up_partitions_with_many_partitions(self, dbt_debug_caplog, mock_aws_service):
        """Test clean_up_partitions with enough partitions to trigger chunking logic."""
        table_name = "table_many_partitions"
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_table(table_name)

        # Create 1100 partitions to test chunking across chunk boundary
        # (PARTITION_PROCESSING_CHUNK_SIZE=1000, so this creates 2 chunks: 1000 + 100)
        # This also tests S3 batch deletion across multiple partition batches
        s3 = boto3.client("s3", region_name=AWS_REGION)
        s3.create_bucket(
            Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": AWS_REGION}
        )

        partition_inputs = []
        start_date = date(2020, 1, 1)
        for i in range(1100):
            dt = (start_date + timedelta(days=i)).isoformat()
            partition_inputs.append(
                {
                    "Values": [dt],
                    "StorageDescriptor": {
                        "Columns": [
                            {"Name": "id", "Type": "string"},
                            {"Name": "country", "Type": "string"},
                        ],
                        "Location": f"s3://{BUCKET}/tables/{table_name}/dt={dt}",
                    },
                }
            )
            # Add one S3 object per partition
            s3.put_object(
                Body=b"{}", Bucket=BUCKET, Key=f"tables/{table_name}/dt={dt}/data.parquet"
            )

        # Glue only allows 100 partitions per batch_create_partition call
        glue = boto3.client("glue", region_name=AWS_REGION)
        for i in range(0, len(partition_inputs), 100):
            batch = partition_inputs[i : i + 100]
            glue.batch_create_partition(
                DatabaseName=DATABASE_NAME, TableName=table_name, PartitionInputList=batch
            )

        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=table_name,
        )
        self.adapter.acquire_connection("dummy")

        # Delete all partitions to test chunking
        self.adapter.clean_up_partitions(relation, "dt >= '2020-01-01'")

        # Verify all S3 objects were deleted
        objs = s3.list_objects_v2(Bucket=BUCKET)
        assert objs.get("KeyCount", 0) == 0

        # Verify all Glue partitions were deleted
        partitions_after = glue.get_partitions(
            DatabaseName=DATABASE_NAME, TableName=table_name
        ).get("Partitions", [])
        assert len(partitions_after) == 0

    @mock_aws
    def test_bulk_delete_from_s3_handles_delete_errors(self, mock_aws_service, dbt_error_caplog):
        """Test that bulk_delete_from_s3 properly parses and handles S3 delete errors."""
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        table_name = "table"
        mock_aws_service.create_table(table_name)
        mock_aws_service.add_data_in_table(table_name)

        self.adapter.acquire_connection("dummy")

        # Create actual S3 objects so the filter returns results
        s3 = boto3.client("s3", region_name=AWS_REGION)
        s3.put_object(Body=b"{}", Bucket=BUCKET, Key="tables/table/dt=2022-01-01/data1.parquet")

        # Mock delete_objects to return an error response in AWS format
        error_response = {
            "Deleted": [],
            "Errors": [
                {
                    "Key": "tables/table/dt=2022-01-01/data1.parquet",
                    "Code": "AccessDenied",
                    "Message": "Access Denied",
                }
            ],
        }

        # Create a mock bucket with a delete_objects method that returns errors
        mock_bucket = MagicMock()
        mock_bucket.delete_objects.return_value = error_response

        # Also need to mock objects.filter to return something
        mock_obj = MagicMock()
        mock_obj.key = "tables/table/dt=2022-01-01/data1.parquet"
        mock_bucket.objects.filter.return_value = [mock_obj]

        # Patch the Bucket creation to return our mock
        with patch("boto3.session.Session.resource") as mock_resource:
            mock_s3_resource = MagicMock()
            mock_s3_resource.Bucket.return_value = mock_bucket
            mock_resource.return_value = mock_s3_resource

            with pytest.raises(
                DbtRuntimeError,
                match=r"Failed to delete 1 object\(s\) from S3 bucket 'test-dbt-athena'",
            ):
                self.adapter.bulk_delete_from_s3(
                    ["s3://test-dbt-athena/tables/table/dt=2022-01-01/"]
                )

            # Verify error was logged with details
            assert "Failed to delete S3 object" in dbt_error_caplog.getvalue()
            assert "Key='tables/table/dt=2022-01-01/data1.parquet'" in dbt_error_caplog.getvalue()
            assert "Code='AccessDenied'" in dbt_error_caplog.getvalue()
            assert "Message='Access Denied'" in dbt_error_caplog.getvalue()

    @mock_aws
    def test_clean_up_partitions_glue_batch_delete_errors_are_raised(
        self, mock_aws_service, dbt_error_caplog
    ):
        """batch_delete_partition can return per-partition errors without raising; verify they are surfaced."""
        table_name = "table"
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_table(table_name)
        mock_aws_service.add_data_in_table(table_name)
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=table_name,
        )
        self.adapter.acquire_connection("dummy")

        batch_delete_error_response = {
            "Errors": [
                {
                    "PartitionValues": ["2022-01-01"],
                    "ErrorDetail": {
                        "ErrorCode": "EntityNotFoundException",
                        "ErrorMessage": "Partition not found",
                    },
                }
            ]
        }

        original_make_api_call = botocore.client.BaseClient._make_api_call

        def mock_make_api_call(self, operation_name, api_params):
            if operation_name == "BatchDeletePartition":
                return batch_delete_error_response
            return original_make_api_call(self, operation_name, api_params)

        with patch.object(botocore.client.BaseClient, "_make_api_call", mock_make_api_call):
            with pytest.raises(
                DbtRuntimeError,
                match=r"Failed to delete 1 partition\(s\) from Glue table",
            ):
                self.adapter.clean_up_partitions(relation, "dt = '2022-01-01'")

        assert "EntityNotFoundException" in dbt_error_caplog.getvalue()
        assert "Partition not found" in dbt_error_caplog.getvalue()

    @mock_aws
    def test_bulk_delete_from_s3_supports_multiple_buckets(self, mock_aws_service):
        """Partitions spanning multiple S3 buckets should all be deleted without error."""
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        self.adapter.acquire_connection("dummy")

        second_bucket = "test-dbt-athena-second"
        s3 = boto3.client("s3", region_name=AWS_REGION)
        s3.create_bucket(
            Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": AWS_REGION}
        )
        s3.create_bucket(
            Bucket=second_bucket, CreateBucketConfiguration={"LocationConstraint": AWS_REGION}
        )
        s3.put_object(Body=b"{}", Bucket=BUCKET, Key="tables/table/dt=2022-01-01/data.parquet")
        s3.put_object(
            Body=b"{}", Bucket=second_bucket, Key="tables/table/dt=2022-01-02/data.parquet"
        )

        # Before fix this raised DbtRuntimeError due to bucket mismatch
        self.adapter.bulk_delete_from_s3(
            [
                f"s3://{BUCKET}/tables/table/dt=2022-01-01/",
                f"s3://{second_bucket}/tables/table/dt=2022-01-02/",
            ]
        )

        assert s3.list_objects_v2(Bucket=BUCKET).get("KeyCount", 0) == 0
        assert s3.list_objects_v2(Bucket=second_bucket).get("KeyCount", 0) == 0

    @mock_aws
    def test_clean_up_partitions_raises_for_oversized_single_condition(self, mock_aws_service):
        """A single partition condition exceeding the Glue expression limit should raise clearly."""
        table_name = "table"
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_table(table_name)
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=table_name,
        )
        self.adapter.acquire_connection("dummy")

        # Construct a single condition that is longer than the 2048-char limit
        oversized_condition = "dt = '" + "x" * 2100 + "'"

        with pytest.raises(DbtRuntimeError, match="Glue API expression limit"):
            self.adapter.clean_up_partitions(relation, [oversized_condition])

    @mock_aws
    def test_clean_up_table_table_does_not_exist(self, dbt_debug_caplog, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        self.adapter.acquire_connection("dummy")
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier="table",
        )
        result = self.adapter.clean_up_table(relation)
        assert result is None
        assert (
            'Table "awsdatacatalog"."test_dbt_athena"."table" does not exists - Ignoring'
            in dbt_debug_caplog.getvalue()
        )

    @mock_aws
    def test_clean_up_table_view(self, dbt_debug_caplog, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        self.adapter.acquire_connection("dummy")
        mock_aws_service.create_view("test_view")
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier="test_view",
            type=RelationType.View,
        )
        result = self.adapter.clean_up_table(relation)
        assert result is None

    @mock_aws
    def test_clean_up_table_delete_table(self, dbt_debug_caplog, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_table("table")
        mock_aws_service.add_data_in_table("table")
        self.adapter.acquire_connection("dummy")
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier="table",
        )
        self.adapter.clean_up_table(relation)
        assert (
            "Deleting table data: path='s3://test-dbt-athena/tables/table', "
            "bucket='test-dbt-athena', "
            "prefix='tables/table/'" in dbt_debug_caplog.getvalue()
        )
        s3 = boto3.client("s3", region_name=AWS_REGION)
        objs = s3.list_objects_v2(Bucket=BUCKET)
        assert objs["KeyCount"] == 0

    @pytest.mark.parametrize(
        "column,quote_config,quote_character,expected",
        [
            pytest.param("col", False, None, "col"),
            pytest.param("col", True, None, '"col"'),
            pytest.param("col", False, "`", "col"),
            pytest.param("col", True, "`", "`col`"),
            pytest.param('a"b', True, None, '"a""b"'),
            pytest.param("a`b", True, "`", "`a``b`"),
        ],
    )
    def test_quote_seed_column(self, column, quote_config, quote_character, expected):
        assert self.adapter.quote_seed_column(column, quote_config, quote_character) == expected

    @mock_aws
    def test__get_one_catalog(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database("foo")
        mock_aws_service.create_database("quux")
        mock_aws_service.create_database("baz")
        mock_aws_service.create_table(table_name="bar", database_name="foo")
        mock_aws_service.create_table(table_name="bar", database_name="quux")
        mock_information_schema = mock.MagicMock()
        mock_information_schema.database = "awsdatacatalog"

        self.adapter.acquire_connection("dummy")
        actual = self.adapter._get_one_catalog(
            mock_information_schema, {"foo", "quux"}, self.used_schemas
        )

        expected_column_names = (
            "table_database",
            "table_schema",
            "table_name",
            "table_type",
            "table_comment",
            "column_name",
            "column_index",
            "column_type",
            "column_comment",
        )
        expected_rows = [
            ("awsdatacatalog", "foo", "bar", "table", None, "id", 0, "string", None),
            ("awsdatacatalog", "foo", "bar", "table", None, "country", 1, "string", None),
            ("awsdatacatalog", "foo", "bar", "table", None, "dt", 2, "date", None),
            ("awsdatacatalog", "quux", "bar", "table", None, "id", 0, "string", None),
            ("awsdatacatalog", "quux", "bar", "table", None, "country", 1, "string", None),
            ("awsdatacatalog", "quux", "bar", "table", None, "dt", 2, "date", None),
        ]
        assert actual.column_names == expected_column_names
        assert len(actual.rows) == len(expected_rows)
        for row in actual.rows.values():
            assert row.values() in expected_rows

        mock_aws_service.create_table_without_type(table_name="qux", database_name="baz")
        with pytest.raises(ValueError):
            self.adapter._get_one_catalog(mock_information_schema, {"baz"}, self.used_schemas)

    @mock_aws
    def test__get_one_catalog_by_relations(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database("foo")
        mock_aws_service.create_database("quux")
        mock_aws_service.create_table(database_name="foo", table_name="bar")
        # we create another relation
        mock_aws_service.create_table(table_name="bar", database_name="quux")

        mock_information_schema = mock.MagicMock()
        mock_information_schema.database = "awsdatacatalog"

        self.adapter.acquire_connection("dummy")

        rel_1 = self.adapter.Relation.create(
            database="awsdatacatalog",
            schema="foo",
            identifier="bar",
        )

        expected_column_names = (
            "table_database",
            "table_schema",
            "table_name",
            "table_type",
            "table_comment",
            "column_name",
            "column_index",
            "column_type",
            "column_comment",
        )

        expected_rows = [
            ("awsdatacatalog", "foo", "bar", "table", None, "id", 0, "string", None),
            ("awsdatacatalog", "foo", "bar", "table", None, "country", 1, "string", None),
            ("awsdatacatalog", "foo", "bar", "table", None, "dt", 2, "date", None),
        ]

        actual = self.adapter._get_one_catalog_by_relations(
            mock_information_schema, [rel_1], self.used_schemas
        )
        assert actual.column_names == expected_column_names
        assert actual.rows == expected_rows

    @mock_aws
    def test__get_one_catalog_shared_catalog(self, mock_aws_service):
        mock_aws_service.create_data_catalog(
            catalog_name=SHARED_DATA_CATALOG_NAME, catalog_id=SHARED_DATA_CATALOG_NAME
        )
        mock_aws_service.create_database("foo", catalog_id=SHARED_DATA_CATALOG_NAME)
        mock_aws_service.create_table(
            table_name="bar", database_name="foo", catalog_id=SHARED_DATA_CATALOG_NAME
        )
        mock_information_schema = mock.MagicMock()
        mock_information_schema.database = SHARED_DATA_CATALOG_NAME

        self.adapter.acquire_connection("dummy")
        actual = self.adapter._get_one_catalog(
            mock_information_schema,
            {"foo"},
            self.used_schemas,
        )

        expected_column_names = (
            "table_database",
            "table_schema",
            "table_name",
            "table_type",
            "table_comment",
            "column_name",
            "column_index",
            "column_type",
            "column_comment",
        )
        expected_rows = [
            ("9876543210", "foo", "bar", "table", None, "id", 0, "string", None),
            ("9876543210", "foo", "bar", "table", None, "country", 1, "string", None),
            ("9876543210", "foo", "bar", "table", None, "dt", 2, "date", None),
        ]

        assert actual.column_names == expected_column_names
        assert len(actual.rows) == len(expected_rows)
        for row in actual.rows.values():
            assert row.values() in expected_rows

    @mock_aws
    def test__get_one_catalog_federated_query_catalog(self, mock_aws_service):
        mock_aws_service.create_data_catalog(
            catalog_name=FEDERATED_QUERY_CATALOG_NAME, catalog_type=AthenaCatalogType.LAMBDA
        )
        mock_information_schema = mock.MagicMock()
        mock_information_schema.database = FEDERATED_QUERY_CATALOG_NAME

        # Original botocore _make_api_call function
        orig = botocore.client.BaseClient._make_api_call

        # Mocking this as list_table_metadata and creating non-glue tables is not supported by moto.
        # Followed this guide: http://docs.getmoto.org/en/latest/docs/services/patching_other_services.html
        def mock_athena_list_table_metadata(self, operation_name, kwarg):
            if operation_name == "ListTableMetadata":
                return {
                    "TableMetadataList": [
                        {
                            "Name": "bar",
                            "TableType": "EXTERNAL_TABLE",
                            "Columns": [
                                {
                                    "Name": "id",
                                    "Type": "string",
                                },
                                {
                                    "Name": "country",
                                    "Type": "string",
                                },
                            ],
                            "PartitionKeys": [
                                {
                                    "Name": "dt",
                                    "Type": "date",
                                },
                            ],
                        }
                    ],
                }
            # If we don't want to patch the API call
            return orig(self, operation_name, kwarg)

        self.adapter.acquire_connection("dummy")
        with patch(
            "botocore.client.BaseClient._make_api_call", new=mock_athena_list_table_metadata
        ):
            actual = self.adapter._get_one_catalog(
                mock_information_schema,
                {"foo"},
                self.used_schemas,
            )

        expected_column_names = (
            "table_database",
            "table_schema",
            "table_name",
            "table_type",
            "table_comment",
            "column_name",
            "column_index",
            "column_type",
            "column_comment",
        )
        expected_rows = [
            (FEDERATED_QUERY_CATALOG_NAME, "foo", "bar", "table", None, "id", 0, "string", None),
            (
                FEDERATED_QUERY_CATALOG_NAME,
                "foo",
                "bar",
                "table",
                None,
                "country",
                1,
                "string",
                None,
            ),
            (FEDERATED_QUERY_CATALOG_NAME, "foo", "bar", "table", None, "dt", 2, "date", None),
        ]

        assert actual.column_names == expected_column_names
        assert len(actual.rows) == len(expected_rows)
        for row in actual.rows.values():
            assert row.values() in expected_rows

    @mock_aws
    def test__get_data_catalog(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        self.adapter.acquire_connection("dummy")
        res = self.adapter._get_data_catalog(DATA_CATALOG_NAME)
        assert {
            "Name": "awsdatacatalog",
            "Type": "GLUE",
            "Parameters": {"catalog-id": DEFAULT_ACCOUNT_ID},
        } == res

    def _test_list_relations_without_caching(self, schema_relation):
        self.adapter.acquire_connection("dummy")
        relations = self.adapter.list_relations_without_caching(schema_relation)
        assert len(relations) == 4
        assert all(isinstance(rel, AthenaRelation) for rel in relations)
        relations.sort(key=lambda rel: rel.name)
        iceberg_table = relations[0]
        other = relations[1]
        table = relations[2]
        view = relations[3]
        assert iceberg_table.name == "iceberg"
        assert iceberg_table.type == "table"
        assert iceberg_table.detailed_table_type == "ICEBERG"
        assert other.name == "other"
        assert other.type == "table"
        assert other.detailed_table_type == ""
        assert table.name == "table"
        assert table.type == "table"
        assert table.detailed_table_type == ""
        assert view.name == "view"
        assert view.type == "view"
        assert view.detailed_table_type == ""

    @mock_aws
    def test_list_relations_without_caching_with_awsdatacatalog(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_table("table")
        mock_aws_service.create_table("other")
        mock_aws_service.create_view("view")
        mock_aws_service.create_table_without_table_type("without_table_type")
        mock_aws_service.create_iceberg_table("iceberg")
        schema_relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            quote_policy=self.adapter.config.quoting,
        )
        self._test_list_relations_without_caching(schema_relation)

    @mock_aws
    def test_list_relations_without_caching_with_other_glue_data_catalog(self, mock_aws_service):
        data_catalog_name = "other_data_catalog"
        mock_aws_service.create_data_catalog(data_catalog_name)
        mock_aws_service.create_database()
        mock_aws_service.create_table("table")
        mock_aws_service.create_table("other")
        mock_aws_service.create_view("view")
        mock_aws_service.create_table_without_table_type("without_table_type")
        mock_aws_service.create_iceberg_table("iceberg")
        schema_relation = self.adapter.Relation.create(
            database=data_catalog_name,
            schema=DATABASE_NAME,
            quote_policy=self.adapter.config.quoting,
        )
        self._test_list_relations_without_caching(schema_relation)

    @mock_aws
    def test_list_relations_without_caching_on_unknown_schema(self, mock_aws_service):
        schema_relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema="unknown_schema",
            quote_policy=self.adapter.config.quoting,
        )
        self.adapter.acquire_connection("dummy")
        relations = self.adapter.list_relations_without_caching(schema_relation)
        assert relations == []

    @mock_aws
    @patch("dbt.adapters.athena.impl.SQLAdapter.list_relations_without_caching", return_value=[])
    def test_list_relations_without_caching_with_non_glue_data_catalog(
        self, parent_list_relations_without_caching, mock_aws_service
    ):
        data_catalog_name = "other_data_catalog"
        mock_aws_service.create_data_catalog(data_catalog_name, AthenaCatalogType.HIVE)
        schema_relation = self.adapter.Relation.create(
            database=data_catalog_name,
            schema=DATABASE_NAME,
            quote_policy=self.adapter.config.quoting,
        )
        self.adapter.acquire_connection("dummy")
        self.adapter.list_relations_without_caching(schema_relation)
        parent_list_relations_without_caching.assert_called_once_with(schema_relation)

    @pytest.mark.parametrize(
        "s3_path,expected",
        [
            (
                "s3://my-bucket/test-dbt/tables/schema/table",
                ("my-bucket", "test-dbt/tables/schema/table/"),
            ),
            (
                "s3://my-bucket/test-dbt/tables/schema/table/",
                ("my-bucket", "test-dbt/tables/schema/table/"),
            ),
        ],
    )
    def test_parse_s3_path(self, s3_path, expected):
        assert self.adapter._parse_s3_path(s3_path) == expected

    @mock_aws
    def test_swap_table_with_partitions(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        self.adapter.acquire_connection("dummy")
        target_table = "target_table"
        source_table = "source_table"
        mock_aws_service.create_table(source_table)
        mock_aws_service.add_partitions_to_table(DATABASE_NAME, source_table)
        mock_aws_service.create_table(target_table)
        mock_aws_service.add_partitions_to_table(DATABASE_NAME, target_table)
        source_relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=source_table,
        )
        target_relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=target_table,
        )
        self.adapter.swap_table(source_relation, target_relation)
        assert (
            self.adapter.get_glue_table_location(target_relation)
            == f"s3://{BUCKET}/tables/{source_table}"
        )

    @mock_aws
    def test_swap_table_without_partitions(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        self.adapter.acquire_connection("dummy")
        target_table = "target_table"
        source_table = "source_table"
        mock_aws_service.create_table_without_partitions(source_table)
        mock_aws_service.create_table_without_partitions(target_table)
        source_relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=source_table,
        )
        target_relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=target_table,
        )
        self.adapter.swap_table(source_relation, target_relation)
        assert (
            self.adapter.get_glue_table_location(target_relation)
            == f"s3://{BUCKET}/tables/{source_table}"
        )

    def _iceberg_swap_relations(self, mock_aws_service, target_create=None):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        self.adapter.acquire_connection("dummy")
        mock_aws_service.create_iceberg_table("source_table")
        (target_create or mock_aws_service.create_iceberg_table)("target_table")
        s3 = boto3.client("s3", region_name=AWS_REGION)
        s3.create_bucket(
            Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": AWS_REGION}
        )
        for table_name in ("source_table", "target_table"):
            s3.put_object(Body=b"{}", Bucket=BUCKET, Key=f"tables/data/{table_name}/data.parquet")
        source_relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME, schema=DATABASE_NAME, identifier="source_table"
        )
        target_relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME, schema=DATABASE_NAME, identifier="target_table"
        )
        return source_relation, target_relation

    def _iceberg_tables_at(self, mock_aws_service, locations):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        self.adapter.acquire_connection("dummy")
        glue = boto3.client("glue", region_name=AWS_REGION)
        s3 = boto3.client("s3", region_name=AWS_REGION)
        s3.create_bucket(
            Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": AWS_REGION}
        )
        relations = []
        for table_name, prefix in locations.items():
            location = f"s3://{BUCKET}/{prefix}"
            glue.create_table(
                DatabaseName=DATABASE_NAME,
                TableInput={
                    "Name": table_name,
                    "StorageDescriptor": {
                        "Columns": [{"Name": "id", "Type": "string"}],
                        "Location": location,
                    },
                    "TableType": "EXTERNAL_TABLE",
                    "Parameters": {
                        "metadata_location": f"{location}/metadata/00001.metadata.json",
                        "table_type": "ICEBERG",
                    },
                },
            )
            s3.put_object(Body=b"{}", Bucket=BUCKET, Key=f"{prefix}/data/{table_name}.parquet")
            relations.append(
                self.adapter.Relation.create(
                    database=DATA_CATALOG_NAME, schema=DATABASE_NAME, identifier=table_name
                )
            )
        return relations

    @staticmethod
    def _s3_keys():
        s3 = boto3.client("s3", region_name=AWS_REGION)
        return [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET).get("Contents", [])]

    @staticmethod
    def _failing_api_call(operation_name, error_code):
        make_api_call = botocore.client.BaseClient._make_api_call

        def api_call(client, operation, kwargs):
            if operation == operation_name:
                raise botocore.exceptions.ClientError(
                    {"Error": {"Code": error_code, "Message": "injected"}}, operation
                )
            return make_api_call(client, operation, kwargs)

        return patch.object(botocore.client.BaseClient, "_make_api_call", api_call)

    @mock_aws
    def test_swap_iceberg_table_keeps_the_new_data_when_it_is_nested_in_the_old_location(
        self, mock_aws_service, dbt_debug_caplog
    ):
        source_relation, target_relation = self._iceberg_tables_at(
            mock_aws_service,
            {"source_table": "tables/target_table/abc123", "target_table": "tables/target_table"},
        )
        self.adapter.swap_iceberg_table(source_relation, target_relation)
        assert self._s3_keys() == [
            "tables/target_table/abc123/data/source_table.parquet",
            "tables/target_table/data/target_table.parquet",
        ]
        assert (
            f"at s3://{BUCKET}/tables/target_table was not deleted" in dbt_debug_caplog.getvalue()
        )

    @mock_aws
    def test_swap_iceberg_table_keeps_the_old_data_when_asked_to(
        self, mock_aws_service, dbt_debug_caplog
    ):
        source_relation, target_relation = self._iceberg_tables_at(
            mock_aws_service,
            {"source_table": "tables/target_table_v2", "target_table": "tables/target_table"},
        )
        self.adapter.swap_iceberg_table(source_relation, target_relation, delete_old_data=False)
        assert len(self._s3_keys()) == 2
        assert (
            f"the old data of {target_relation.render()} at s3://{BUCKET}/tables/target_table "
            "was not deleted" in dbt_debug_caplog.getvalue()
        )

    @mock_aws
    def test_swap_iceberg_table_keeps_the_data_when_the_locations_are_the_same(
        self, mock_aws_service
    ):
        source_relation, target_relation = self._iceberg_tables_at(
            mock_aws_service,
            {"source_table": "tables/target_table/", "target_table": "tables/target_table"},
        )
        self.adapter.swap_iceberg_table(source_relation, target_relation)
        assert len(self._s3_keys()) == 2

    @mock_aws
    def test_swap_iceberg_table_deletes_the_old_data_of_a_sibling_location(self, mock_aws_service):
        source_relation, target_relation = self._iceberg_tables_at(
            mock_aws_service,
            {"source_table": "tables/target_table_v2", "target_table": "tables/target_table"},
        )
        self.adapter.swap_iceberg_table(source_relation, target_relation)
        assert self._s3_keys() == ["tables/target_table_v2/data/source_table.parquet"]

    @mock_aws
    def test_swap_iceberg_table_explains_a_failure_to_remove_the_source_table(
        self, mock_aws_service
    ):
        source_relation, target_relation = self._iceberg_tables_at(
            mock_aws_service,
            {"source_table": "tables/target_table/abc123", "target_table": "tables/target_table"},
        )
        with self._failing_api_call("DeleteTable", "AccessDeniedException"):
            with pytest.raises(DbtRuntimeError, match="shares its data with"):
                self.adapter.swap_iceberg_table(source_relation, target_relation)
        glue = boto3.client("glue", region_name=AWS_REGION)
        target_table = glue.get_table(DatabaseName=DATABASE_NAME, Name="target_table")["Table"]
        assert target_table["StorageDescriptor"]["Location"] == (
            f"s3://{BUCKET}/tables/target_table/abc123"
        )
        assert len(self._s3_keys()) == 2

    @mock_aws
    def test_swap_iceberg_table_changes_nothing_when_the_target_was_changed_concurrently(
        self, mock_aws_service
    ):
        source_relation, target_relation = self._iceberg_tables_at(
            mock_aws_service,
            {"source_table": "tables/source_table", "target_table": "tables/target_table"},
        )
        with self._failing_api_call("UpdateTable", "ConcurrentModificationException"):
            with pytest.raises(botocore.exceptions.ClientError):
                self.adapter.swap_iceberg_table(source_relation, target_relation)
        glue = boto3.client("glue", region_name=AWS_REGION)
        assert glue.get_table(DatabaseName=DATABASE_NAME, Name="source_table")
        target_table = glue.get_table(DatabaseName=DATABASE_NAME, Name="target_table")["Table"]
        assert (
            target_table["StorageDescriptor"]["Location"] == f"s3://{BUCKET}/tables/target_table"
        )
        assert len(self._s3_keys()) == 2

    @mock_aws
    def test_shares_data_with(self, mock_aws_service):
        target, nested, sibling, same = self._iceberg_tables_at(
            mock_aws_service,
            {
                "target_table": "tables/target_table",
                "nested_table": "tables/target_table/abc123",
                "sibling_table": "tables/target_table_v2",
                "same_table": "tables/target_table/",
            },
        )
        missing = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME, schema=DATABASE_NAME, identifier="missing_table"
        )
        assert self.adapter.shares_data_with(nested, target)
        assert self.adapter.shares_data_with(target, nested)
        assert self.adapter.shares_data_with(same, target)
        assert not self.adapter.shares_data_with(sibling, target)
        assert not self.adapter.shares_data_with(missing, target)

    @mock_aws
    def test_shares_data_with_compares_metadata_locations(self, mock_aws_service):
        target, other = self._iceberg_tables_at(
            mock_aws_service,
            {"target_table": "tables/target_table", "other_table": "tables/other_table"},
        )
        glue = boto3.client("glue", region_name=AWS_REGION)
        other_table = glue.get_table(DatabaseName=DATABASE_NAME, Name="other_table")["Table"]
        glue.update_table(
            DatabaseName=DATABASE_NAME,
            TableInput={
                "Name": "other_table",
                "StorageDescriptor": other_table["StorageDescriptor"],
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {
                    "metadata_location": f"s3://{BUCKET}/tables/target_table/metadata/2.json",
                    "table_type": "ICEBERG",
                },
            },
        )
        assert self.adapter.shares_data_with(other, target)

    @mock_aws
    def test_swap_iceberg_table(self, mock_aws_service):
        source_relation, target_relation = self._iceberg_swap_relations(mock_aws_service)
        self.adapter.swap_iceberg_table(source_relation, target_relation)
        glue = boto3.client("glue", region_name=AWS_REGION)
        target_table = glue.get_table(DatabaseName=DATABASE_NAME, Name="target_table")["Table"]
        assert target_table["StorageDescriptor"]["Location"] == (
            f"s3://{BUCKET}/tables/data/source_table"
        )
        assert target_table["Parameters"]["metadata_location"] == (
            f"s3://{BUCKET}/tables/metadata/source_table/123.json"
        )
        assert "previous_metadata_location" not in target_table["Parameters"]

    @mock_aws
    def test_swap_iceberg_table_removes_the_source_table_but_not_its_data(self, mock_aws_service):
        source_relation, target_relation = self._iceberg_swap_relations(mock_aws_service)
        self.adapter.swap_iceberg_table(source_relation, target_relation)
        glue = boto3.client("glue", region_name=AWS_REGION)
        with pytest.raises(glue.exceptions.EntityNotFoundException):
            glue.get_table(DatabaseName=DATABASE_NAME, Name="source_table")
        s3 = boto3.client("s3", region_name=AWS_REGION)
        keys = [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET).get("Contents", [])]
        assert "tables/data/source_table/data.parquet" in keys

    @mock_aws
    def test_swap_iceberg_table_deletes_the_old_data_of_the_target_table(self, mock_aws_service):
        source_relation, target_relation = self._iceberg_swap_relations(mock_aws_service)
        self.adapter.swap_iceberg_table(source_relation, target_relation)
        s3 = boto3.client("s3", region_name=AWS_REGION)
        keys = [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET).get("Contents", [])]
        assert "tables/data/target_table/data.parquet" not in keys

    @mock_aws
    def test_swap_iceberg_table_keeps_the_owner_and_description_of_the_target(
        self, mock_aws_service
    ):
        source_relation, target_relation = self._iceberg_swap_relations(mock_aws_service)
        glue = boto3.client("glue", region_name=AWS_REGION)
        target_table = glue.get_table(DatabaseName=DATABASE_NAME, Name="target_table")["Table"]
        glue.update_table(
            DatabaseName=DATABASE_NAME,
            TableInput={
                "Name": "target_table",
                "Owner": "the-owner",
                "Description": "the description",
                "StorageDescriptor": target_table["StorageDescriptor"],
                "PartitionKeys": target_table["PartitionKeys"],
                "TableType": target_table["TableType"],
                "Parameters": target_table["Parameters"],
            },
        )
        self.adapter.swap_iceberg_table(source_relation, target_relation)
        target_table = glue.get_table(DatabaseName=DATABASE_NAME, Name="target_table")["Table"]
        assert target_table["Owner"] == "the-owner"
        assert target_table["Description"] == "the description"
        assert target_table["StorageDescriptor"]["Location"] == (
            f"s3://{BUCKET}/tables/data/source_table"
        )

    @mock_aws
    def test_swap_iceberg_table_raises_when_the_target_does_not_exist(self, mock_aws_service):
        source_relation, _ = self._iceberg_swap_relations(mock_aws_service)
        missing_relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME, schema=DATABASE_NAME, identifier="missing_table"
        )
        with pytest.raises(DbtRuntimeError, match="was not found in the Glue catalog"):
            self.adapter.swap_iceberg_table(source_relation, missing_relation)
        glue = boto3.client("glue", region_name=AWS_REGION)
        assert glue.get_table(DatabaseName=DATABASE_NAME, Name="source_table")

    def test_swap_iceberg_table_raises_for_s3_tables(self):
        self.adapter.acquire_connection("dummy")
        source_relation = self.adapter.Relation.create(
            database="s3tablescatalog/my-bucket", schema="my_namespace", identifier="t__ha"
        )
        target_relation = self.adapter.Relation.create(
            database="s3tablescatalog/my-bucket", schema="my_namespace", identifier="t"
        )
        with patch.object(self.adapter, "get_glue_table") as get_glue_table:
            with pytest.raises(DbtRuntimeError, match="S3 Tables catalog"):
                self.adapter.swap_iceberg_table(source_relation, target_relation)
        get_glue_table.assert_not_called()

    @mock_aws
    def test_swap_iceberg_table_raises_when_the_target_is_not_an_iceberg_table(
        self, mock_aws_service
    ):
        source_relation, target_relation = self._iceberg_swap_relations(
            mock_aws_service, target_create=mock_aws_service.create_table_without_partitions
        )
        with pytest.raises(DbtRuntimeError, match="is not an Iceberg table"):
            self.adapter.swap_iceberg_table(source_relation, target_relation)
        glue = boto3.client("glue", region_name=AWS_REGION)
        assert glue.get_table(DatabaseName=DATABASE_NAME, Name="source_table")

    @mock_aws
    def test_swap_table_with_partitions_to_one_without(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        self.adapter.acquire_connection("dummy")
        target_table = "target_table"
        source_table = "source_table"
        # source table does not have partitions
        mock_aws_service.create_table_without_partitions(source_table)

        # the target table has partitions
        mock_aws_service.create_table(target_table)
        mock_aws_service.add_partitions_to_table(DATABASE_NAME, target_table)

        source_relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=source_table,
        )
        target_relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=target_table,
        )

        self.adapter.swap_table(source_relation, target_relation)
        glue_client = boto3.client("glue", region_name=AWS_REGION)

        target_table_partitions = glue_client.get_partitions(
            DatabaseName=DATABASE_NAME, TableName=target_table
        ).get("Partitions")

        assert (
            self.adapter.get_glue_table_location(target_relation)
            == f"s3://{BUCKET}/tables/{source_table}"
        )
        assert len(target_table_partitions) == 0

    @mock_aws
    def test_swap_table_with_no_partitions_to_one_with(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        self.adapter.acquire_connection("dummy")
        target_table = "target_table"
        source_table = "source_table"
        mock_aws_service.create_table(source_table)
        mock_aws_service.add_partitions_to_table(DATABASE_NAME, source_table)
        mock_aws_service.create_table_without_partitions(target_table)
        glue_client = boto3.client("glue", region_name=AWS_REGION)
        target_table_partitions = glue_client.get_partitions(
            DatabaseName=DATABASE_NAME, TableName=target_table
        ).get("Partitions")
        assert len(target_table_partitions) == 0
        source_relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=source_table,
        )
        target_relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=target_table,
        )
        self.adapter.swap_table(source_relation, target_relation)
        target_table_partitions_after = glue_client.get_partitions(
            DatabaseName=DATABASE_NAME, TableName=target_table
        ).get("Partitions")

        assert (
            self.adapter.get_glue_table_location(target_relation)
            == f"s3://{BUCKET}/tables/{source_table}"
        )
        assert len(target_table_partitions_after) == 26

    @mock_aws
    def test__get_glue_table_versions_to_expire(self, mock_aws_service, dbt_debug_caplog):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        self.adapter.acquire_connection("dummy")
        table_name = "my_table"
        mock_aws_service.create_table(table_name)
        mock_aws_service.add_table_version(DATABASE_NAME, table_name)
        mock_aws_service.add_table_version(DATABASE_NAME, table_name)
        mock_aws_service.add_table_version(DATABASE_NAME, table_name)
        glue = boto3.client("glue", region_name=AWS_REGION)
        table_versions = glue.get_table_versions(
            DatabaseName=DATABASE_NAME, TableName=table_name
        ).get("TableVersions")
        assert len(table_versions) == 4
        version_to_keep = 1
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=table_name,
        )
        versions_to_expire = self.adapter._get_glue_table_versions_to_expire(
            relation, version_to_keep
        )
        assert len(versions_to_expire) == 3
        assert [v["VersionId"] for v in versions_to_expire] == ["3", "2", "1"]

    @mock_aws
    def test_expire_glue_table_versions(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        self.adapter.acquire_connection("dummy")
        table_name = "my_table"
        mock_aws_service.create_table(table_name)
        mock_aws_service.add_table_version(DATABASE_NAME, table_name)
        mock_aws_service.add_table_version(DATABASE_NAME, table_name)
        mock_aws_service.add_table_version(DATABASE_NAME, table_name)
        glue = boto3.client("glue", region_name=AWS_REGION)
        table_versions = glue.get_table_versions(
            DatabaseName=DATABASE_NAME, TableName=table_name
        ).get("TableVersions")
        assert len(table_versions) == 4
        version_to_keep = 1
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=table_name,
        )
        self.adapter.expire_glue_table_versions(relation, version_to_keep, False)
        # TODO delete_table_version is not implemented in moto
        # TODO moto issue https://github.com/getmoto/moto/issues/5952
        # assert len(result) == 3

    @mock_aws
    def test_upload_seed_to_s3(self, mock_aws_service):
        seed_table = agate.Table.from_object(seed_data)
        self.adapter.acquire_connection("dummy")

        database = "db_seeds"
        table = "data"

        s3_client = boto3.client("s3", region_name=AWS_REGION)
        s3_client.create_bucket(
            Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": AWS_REGION}
        )

        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=database,
            identifier=table,
        )

        location = self.adapter.upload_seed_to_s3(
            relation,
            seed_table,
            s3_data_dir=f"s3://{BUCKET}",
            s3_data_naming="schema_table",
            external_location=None,
        )

        prefix = "db_seeds/data"
        objects = s3_client.list_objects(Bucket=BUCKET, Prefix=prefix).get("Contents")

        assert location == f"s3://{BUCKET}/{prefix}"
        assert len(objects) == 1
        assert objects[0].get("Key").endswith(".csv")

    @mock_aws
    def test_upload_seed_to_s3_external_location(self, mock_aws_service):
        seed_table = agate.Table.from_object(seed_data)
        self.adapter.acquire_connection("dummy")

        bucket = "my-external-location"
        prefix = "seeds/one"
        external_location = f"s3://{bucket}/{prefix}"

        s3_client = boto3.client("s3", region_name=AWS_REGION)
        s3_client.create_bucket(
            Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": AWS_REGION}
        )

        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema="db_seeds",
            identifier="data",
        )

        location = self.adapter.upload_seed_to_s3(
            relation,
            seed_table,
            s3_data_dir=None,
            s3_data_naming="schema_table",
            external_location=external_location,
        )

        objects = s3_client.list_objects(Bucket=bucket, Prefix=prefix).get("Contents")

        assert location == f"s3://{bucket}/{prefix}"
        assert len(objects) == 1
        assert objects[0].get("Key").endswith(".csv")

    @mock_aws
    def test_get_work_group_output_location(self, mock_aws_service):
        self.adapter.acquire_connection("dummy")
        mock_aws_service.create_work_group_with_output_location_enforced(ATHENA_WORKGROUP)
        work_group_location_enforced = self.adapter.is_work_group_output_location_enforced()
        assert work_group_location_enforced

    def test_get_work_group_output_location_if_workgroup_check_is_skipepd(self):
        settings = {
            "skip_workgroup_check": True,
        }

        self.config = TestAthenaAdapter._config_from_settings(settings)
        self.adapter.acquire_connection("dummy")

        work_group_location_enforced = self.adapter.is_work_group_output_location_enforced()
        assert not work_group_location_enforced

    @mock_aws
    def test_get_engine_version(self, mock_aws_service):
        self.adapter.acquire_connection("dummy")
        mock_aws_service.create_work_group_with_engine_version(
            ATHENA_WORKGROUP, "Athena engine version 3"
        )
        assert self.adapter.get_engine_version() == "Athena engine version 3"
        assert not self.adapter.is_duckdb_engine()

    @mock_aws
    def test_get_engine_version_duckdb(self, mock_aws_service):
        self.adapter.acquire_connection("dummy")
        mock_aws_service.create_work_group_with_engine_version(ATHENA_WORKGROUP, "DuckDB")
        assert self.adapter.get_engine_version() == "DuckDB"
        assert self.adapter.is_duckdb_engine()

    def test_get_engine_version_of_the_primary_work_group_when_none_is_configured(self):
        self.config = TestAthenaAdapter._config_from_settings({"work_group": None})
        self.adapter.acquire_connection("dummy")
        work_group = {
            "WorkGroup": {"Configuration": {"EngineVersion": {"EffectiveEngineVersion": "DuckDB"}}}
        }
        with patch.object(
            self.adapter, "_get_work_group", return_value=work_group
        ) as get_work_group:
            assert self.adapter.get_engine_version() == "DuckDB"
        get_work_group.assert_called_once_with("primary")

    def _probe_returning(self, engine_version):
        response = AthenaAdapterResponse(_message="OK 1", code="OK", query_id="probe-query-id")
        execute = patch.object(self.adapter, "execute", return_value=(response, None))
        get_query_engine_version = patch.object(
            self.adapter, "_get_query_engine_version", return_value=engine_version
        )
        return execute, get_query_engine_version

    def test_get_engine_version_from_a_probe_query_if_workgroup_check_is_skipped(self):
        self.config = TestAthenaAdapter._config_from_settings({"skip_workgroup_check": True})
        self.adapter.acquire_connection("dummy")
        execute, get_query_engine_version = self._probe_returning("DuckDB")
        with execute as execute_mock, get_query_engine_version as get_query_engine_version_mock:
            assert self.adapter.get_engine_version() == "DuckDB"
            assert self.adapter.is_duckdb_engine()
        execute_mock.assert_called_once_with("select 1")
        get_query_engine_version_mock.assert_called_once_with("probe-query-id")

    @mock_aws
    def test_get_engine_version_from_a_probe_query_if_the_work_group_cant_be_read(
        self, mock_aws_service
    ):
        self.adapter.acquire_connection("dummy")
        execute, get_query_engine_version = self._probe_returning("DuckDB")
        with execute as execute_mock, get_query_engine_version:
            assert self.adapter.get_engine_version() == "DuckDB"
        execute_mock.assert_called_once_with("select 1")

    def test_get_engine_version_from_a_probe_query_if_the_work_group_cant_be_reached(self):
        self.adapter.acquire_connection("dummy")
        connection_error = botocore.exceptions.EndpointConnectionError(
            endpoint_url="https://athena.eu-west-1.amazonaws.com"
        )
        execute, get_query_engine_version = self._probe_returning("DuckDB")
        with (
            patch.object(self.adapter, "_get_work_group", side_effect=connection_error),
            execute as execute_mock,
            get_query_engine_version,
        ):
            assert self.adapter.get_engine_version() == "DuckDB"
        execute_mock.assert_called_once_with("select 1")

    def test_get_engine_version_probes_only_once(self):
        self.config = TestAthenaAdapter._config_from_settings({"skip_workgroup_check": True})
        self.adapter.acquire_connection("dummy")
        execute, get_query_engine_version = self._probe_returning("DuckDB")
        with execute as execute_mock, get_query_engine_version:
            self.adapter.get_engine_version()
            self.adapter.is_duckdb_engine()
            self.adapter.is_duckdb_engine()
        execute_mock.assert_called_once()

    def test_get_engine_version_detects_once_when_called_concurrently(self):
        detections = []

        def detect():
            detections.append(1)
            time.sleep(0.05)
            return "DuckDB"

        with patch.object(self.adapter, "_detect_engine_version", side_effect=detect):
            with ThreadPoolExecutor(max_workers=4) as executor:
                results = list(executor.map(lambda _: self.adapter.get_engine_version(), range(8)))
        assert results == ["DuckDB"] * 8
        assert len(detections) == 1

    def test_get_engine_version_if_workgroup_check_and_probe_are_skipped(self, dbt_debug_caplog):
        self.config = TestAthenaAdapter._config_from_settings(
            {"skip_workgroup_check": True, "skip_engine_version_probe": True}
        )
        self.adapter.acquire_connection("dummy")
        with patch.object(self.adapter, "execute") as execute_mock:
            assert self.adapter.get_engine_version() is None
            assert not self.adapter.is_duckdb_engine()
        execute_mock.assert_not_called()
        assert "assuming Athena engine version 3" in dbt_debug_caplog.getvalue()

    @mock_aws
    def test_get_work_group_output_location_no_location(self, mock_aws_service):
        self.adapter.acquire_connection("dummy")
        mock_aws_service.create_work_group_no_output_location(ATHENA_WORKGROUP)
        work_group_location_enforced = self.adapter.is_work_group_output_location_enforced()
        assert not work_group_location_enforced

    @mock_aws
    def test_get_work_group_output_location_not_enforced(self, mock_aws_service):
        self.adapter.acquire_connection("dummy")
        mock_aws_service.create_work_group_with_output_location_not_enforced(ATHENA_WORKGROUP)
        work_group_location_enforced = self.adapter.is_work_group_output_location_enforced()
        assert not work_group_location_enforced

    @mock_aws
    def test_persist_docs_to_glue_no_comment(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        self.adapter.acquire_connection("dummy")
        table_name = "my_table"
        mock_aws_service.create_table(table_name)
        schema_relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=table_name,
        )
        self.adapter.persist_docs_to_glue(
            schema_relation,
            {
                "description": """
                        A table with str, 123, &^% \" and '

                          and an other paragraph.
                    """,
                "columns": {
                    "id": {
                        "meta": {"primary_key": "true"},
                        "description": """
                        A column with str, 123, &^% \" and '

                          and an other paragraph.
                    """,
                    }
                },
            },
            False,
            False,
        )
        glue = boto3.client("glue", region_name=AWS_REGION)
        table = glue.get_table(DatabaseName=DATABASE_NAME, Name=table_name).get("Table")
        assert not table.get("Description", "")
        assert not table["Parameters"].get("comment")
        assert all(not col.get("Comment") for col in table["StorageDescriptor"]["Columns"])
        assert all(not col.get("Parameters") for col in table["StorageDescriptor"]["Columns"])

    @mock_aws
    def test_persist_docs_to_glue_comment(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        self.adapter.acquire_connection("dummy")
        table_name = "my_table"
        mock_aws_service.create_table(table_name)
        schema_relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME,
            schema=DATABASE_NAME,
            identifier=table_name,
        )
        self.adapter.persist_docs_to_glue(
            schema_relation,
            {
                "description": """
                        A table with str, 123, &^% \" and '

                          and an other paragraph.
                    """,
                "columns": {
                    "id": {
                        "meta": {"primary_key": True},
                        "description": """
                        A column with str, 123, &^% \" and '

                          and an other paragraph.
                    """,
                    }
                },
            },
            True,
            True,
        )
        glue = boto3.client("glue", region_name=AWS_REGION)
        table = glue.get_table(DatabaseName=DATABASE_NAME, Name=table_name).get("Table")
        assert (
            table["Description"] == "A table with str, 123, &^% \" and ' and an other paragraph."
        )
        assert (
            table["Parameters"]["comment"]
            == "A table with str, 123, &^% \" and ' and an other paragraph."
        )
        col_id = [col for col in table["StorageDescriptor"]["Columns"] if col["Name"] == "id"][0]
        assert col_id["Comment"] == "A column with str, 123, &^% \" and ' and an other paragraph."
        assert col_id["Parameters"] == {"primary_key": "True"}

    @mock_aws
    def test_list_schemas(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database(name="foo")
        mock_aws_service.create_database(name="bar")
        mock_aws_service.create_database(name="quux")
        self.adapter.acquire_connection("dummy")
        res = self.adapter.list_schemas("")
        assert sorted(res) == ["bar", "foo", "quux"]

    @mock_aws
    def test_check_schema_exists(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database(name="existing_schema")
        self.adapter.acquire_connection("dummy")
        assert self.adapter.check_schema_exists(DATA_CATALOG_NAME, "existing_schema") is True
        assert self.adapter.check_schema_exists(DATA_CATALOG_NAME, "non_existing_schema") is False

    @mock_aws
    def test_check_schema_exists_with_other_glue_data_catalog(self, mock_aws_service):
        data_catalog_name = "other_data_catalog"
        mock_aws_service.create_data_catalog(data_catalog_name)
        mock_aws_service.create_database(name="existing_schema")
        self.adapter.acquire_connection("dummy")
        assert self.adapter.check_schema_exists(data_catalog_name, "existing_schema") is True
        assert self.adapter.check_schema_exists(data_catalog_name, "non_existing_schema") is False

    @mock_aws
    @patch("dbt.adapters.athena.impl.SQLAdapter.check_schema_exists", return_value=True)
    def test_check_schema_exists_with_non_glue_data_catalog(
        self, parent_check_schema_exists, mock_aws_service
    ):
        data_catalog_name = "other_data_catalog"
        mock_aws_service.create_data_catalog(data_catalog_name, AthenaCatalogType.HIVE)
        self.adapter.acquire_connection("dummy")
        self.adapter.check_schema_exists(data_catalog_name, DATABASE_NAME)
        parent_check_schema_exists.assert_called_once_with(data_catalog_name, DATABASE_NAME)

    @mock_aws
    def test_get_columns_in_relation(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_table("tbl_name")
        self.adapter.acquire_connection("dummy")
        columns = self.adapter.get_columns_in_relation(
            self.adapter.Relation.create(
                database=DATA_CATALOG_NAME,
                schema=DATABASE_NAME,
                identifier="tbl_name",
            )
        )
        assert columns == [
            AthenaColumn(column="id", dtype="string", table_type=TableType.TABLE),
            AthenaColumn(column="country", dtype="string", table_type=TableType.TABLE),
            AthenaColumn(column="dt", dtype="date", table_type=TableType.TABLE),
        ]

    @mock_aws
    def test_get_columns_in_relation_not_found_table(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        self.adapter.acquire_connection("dummy")
        columns = self.adapter.get_columns_in_relation(
            self.adapter.Relation.create(
                database=DATA_CATALOG_NAME,
                schema=DATABASE_NAME,
                identifier="tbl_name",
            )
        )
        assert columns == []

    @mock_aws
    def test_delete_from_glue_catalog(self, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_table("tbl_name")
        self.adapter.acquire_connection("dummy")
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME, schema=DATABASE_NAME, identifier="tbl_name"
        )
        self.adapter.delete_from_glue_catalog(relation)
        glue = boto3.client("glue", region_name=AWS_REGION)
        tables_list = glue.get_tables(DatabaseName=DATABASE_NAME).get("TableList")
        assert tables_list == []

    @mock_aws
    def test_delete_from_glue_catalog_not_found_table(self, dbt_debug_caplog, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_table("tbl_name")
        self.adapter.acquire_connection("dummy")
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME, schema=DATABASE_NAME, identifier="tbl_does_not_exist"
        )
        delete_table = self.adapter.delete_from_glue_catalog(relation)
        assert delete_table is None
        error_msg = f"Table {relation.render()} does not exist and will not be deleted, ignoring"
        assert error_msg in dbt_debug_caplog.getvalue()

    @mock_aws
    def test__get_relation_type_table(self, dbt_debug_caplog, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_table("test_table")
        self.adapter.acquire_connection("dummy")
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME, schema=DATABASE_NAME, identifier="test_table"
        )
        table_type = self.adapter.get_glue_table_type(relation)
        assert table_type == TableType.TABLE

    @mock_aws
    def test__get_relation_type_with_no_type(self, dbt_debug_caplog, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_table_without_table_type("test_table")
        self.adapter.acquire_connection("dummy")
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME, schema=DATABASE_NAME, identifier="test_table"
        )
        with pytest.raises(ValueError):
            self.adapter.get_glue_table_type(relation)

    @mock_aws
    def test__get_relation_type_view(self, dbt_debug_caplog, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_view("test_view")
        self.adapter.acquire_connection("dummy")
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME, schema=DATABASE_NAME, identifier="test_view"
        )
        table_type = self.adapter.get_glue_table_type(relation)
        assert table_type == TableType.VIEW

    @mock_aws
    def test__get_relation_type_iceberg(self, dbt_debug_caplog, mock_aws_service):
        mock_aws_service.create_data_catalog()
        mock_aws_service.create_database()
        mock_aws_service.create_iceberg_table("test_iceberg")
        self.adapter.acquire_connection("dummy")
        relation = self.adapter.Relation.create(
            database=DATA_CATALOG_NAME, schema=DATABASE_NAME, identifier="test_iceberg"
        )
        table_type = self.adapter.get_glue_table_type(relation)
        assert table_type == TableType.ICEBERG

    @pytest.mark.parametrize(
        "column,expected",
        [
            pytest.param(
                {
                    "Name": "user_id",
                    "Type": "int",
                    "Parameters": {"iceberg.field.current": "true"},
                },
                True,
            ),
            pytest.param(
                {
                    "Name": "user_id",
                    "Type": "int",
                    "Parameters": {"iceberg.field.current": "false"},
                },
                False,
            ),
            pytest.param({"Name": "user_id", "Type": "int"}, True),
        ],
    )
    def test__is_current_column(self, column, expected):
        assert self.adapter._is_current_column(column) == expected

    @pytest.mark.parametrize(
        "partition_keys, expected_result",
        [
            (
                ["year(date_col)", "bucket(col_name, 10)", "default_partition_key"],
                "date_trunc('year', date_col), col_name, default_partition_key",
            ),
        ],
    )
    def test_format_partition_keys(self, partition_keys, expected_result):
        assert self.adapter.format_partition_keys(partition_keys) == expected_result

    @pytest.mark.parametrize(
        "partition_key, expected_result",
        [
            ("month(hidden)", "date_trunc('month', hidden)"),
            ("bucket(bucket_col, 10)", "bucket_col"),
            ("regular_col", "regular_col"),
        ],
    )
    def test_format_one_partition_key(self, partition_key, expected_result):
        assert self.adapter.format_one_partition_key(partition_key) == expected_result

    def test_murmur3_hash_with_int(self):
        bucket_number = self.adapter.murmur3_hash(123, 100)
        assert isinstance(bucket_number, int)
        assert 0 <= bucket_number < 100
        assert bucket_number == 54

    @pytest.mark.skipif(
        sys.platform == "win32", reason="%s (seconds from epoch) is not supported on Windows"
    )
    def test_murmur3_hash_with_date(self):
        d = datetime.date.today()
        bucket_number = self.adapter.murmur3_hash(d, 100)
        assert isinstance(d, datetime.date)
        assert isinstance(bucket_number, int)
        assert 0 <= bucket_number < 100

    def test_murmur3_hash_with_datetime(self):
        dt = datetime.datetime.now()
        bucket_number = self.adapter.murmur3_hash(dt, 100)
        assert isinstance(dt, datetime.datetime)
        assert isinstance(bucket_number, int)
        assert 0 <= bucket_number < 100

    def test_murmur3_hash_with_str(self):
        bucket_number = self.adapter.murmur3_hash("test_string", 100)
        assert isinstance(bucket_number, int)
        assert 0 <= bucket_number < 100
        assert bucket_number == 88

    def test_murmur3_hash_uniqueness(self):
        # Ensuring different inputs produce different hashes
        hash1 = self.adapter.murmur3_hash("string1", 100)
        hash2 = self.adapter.murmur3_hash("string2", 100)
        assert hash1 != hash2

    def test_murmur3_hash_with_unsupported_type(self):
        with pytest.raises(TypeError):
            self.adapter.murmur3_hash([1, 2, 3], 100)

    @pytest.mark.parametrize(
        "value, column_type, expected_result",
        [
            (None, "integer", ("null", " is ")),
            (42, "integer", ("42", "=")),
            ("O'Reilly", "string", ("'O''Reilly'", "=")),
            ("test", "string", ("'test'", "=")),
            ("2021-01-01", "date", ("DATE'2021-01-01'", "=")),
            ("2021-01-01 12:00:00", "timestamp", ("TIMESTAMP'2021-01-01 12:00:00'", "=")),
        ],
    )
    def test_format_value_for_partition(self, value, column_type, expected_result):
        assert self.adapter.format_value_for_partition(value, column_type) == expected_result

    def test_format_unsupported_type(self):
        with pytest.raises(ValueError):
            self.adapter.format_value_for_partition("test", "unsupported_type")

    @mock_aws
    def test_drop_glue_database(self):
        glue_client: GlueClient = boto3.client("glue", region_name=AWS_REGION)
        test_input = {"Name": "test"}
        glue_client.create_database(DatabaseInput=test_input)
        database_list = glue_client.get_databases()["DatabaseList"]
        assert [test_input["Name"]] == [db["Name"] for db in database_list]
        self.adapter.acquire_connection("dummy")
        self.adapter.drop_glue_database(database_name=test_input["Name"])
        assert glue_client.get_databases()["DatabaseList"] == []


class TestAthenaFilterCatalog:
    def test__catalog_filter_table(self):
        column_names = ["table_name", "table_database", "table_schema", "something"]
        rows = [
            ["foo", "a", "b", "1234"],  # include
            ["foo", "a", "1234", "1234"],  # include, w/ table schema as str
            ["foo", "c", "B", "1234"],  # skip
            ["1234", "A", "B", "1234"],  # include, w/ table name as str
        ]
        table = agate.Table(rows, column_names, agate_helper.DEFAULT_TYPE_TESTER)

        result = AthenaAdapter._catalog_filter_table(table, frozenset({("a", "B"), ("a", "1234")}))
        assert len(result) == 3
        for row in result.rows:
            assert isinstance(row["table_schema"], str)
            assert isinstance(row["table_database"], str)
            assert isinstance(row["table_name"], str)
            assert isinstance(row["something"], decimal.Decimal)


class TestAthenaAdapterConversions(TestAdapterConversions):
    def test_convert_text_type(self):
        rows = [
            ["", "a1", "stringval1"],
            ["", "a2", "stringvalasdfasdfasdfa"],
            ["", "a3", "stringval3"],
        ]
        agate_table = self._make_table_of(rows, agate.Text)
        expected = ["string", "string", "string"]
        for col_idx, expect in enumerate(expected):
            assert AthenaAdapter.convert_text_type(agate_table, col_idx) == expect

    def test_convert_number_type(self):
        rows = [
            ["", "23.98", "-1"],
            ["", "12.78", "-2"],
            ["", "79.41", "-3"],
        ]
        agate_table = self._make_table_of(rows, agate.Number)
        expected = ["integer", "double", "integer"]
        for col_idx, expect in enumerate(expected):
            assert AthenaAdapter.convert_number_type(agate_table, col_idx) == expect

    def test_convert_boolean_type(self):
        rows = [
            ["", "false", "true"],
            ["", "false", "false"],
            ["", "false", "true"],
        ]
        agate_table = self._make_table_of(rows, agate.Boolean)
        expected = ["boolean", "boolean", "boolean"]
        for col_idx, expect in enumerate(expected):
            assert AthenaAdapter.convert_boolean_type(agate_table, col_idx) == expect

    def test_convert_datetime_type(self):
        rows = [
            ["", "20190101T01:01:01Z", "2019-01-01 01:01:01"],
            ["", "20190102T01:01:01Z", "2019-01-01 01:01:01"],
            ["", "20190103T01:01:01Z", "2019-01-01 01:01:01"],
        ]
        agate_table = self._make_table_of(
            rows, [agate.DateTime, agate_helper.ISODateTime, agate.DateTime]
        )
        expected = ["timestamp", "timestamp", "timestamp"]
        for col_idx, expect in enumerate(expected):
            assert AthenaAdapter.convert_datetime_type(agate_table, col_idx) == expect

    def test_convert_date_type(self):
        rows = [
            ["", "2019-01-01", "2019-01-04"],
            ["", "2019-01-02", "2019-01-04"],
            ["", "2019-01-03", "2019-01-04"],
        ]
        agate_table = self._make_table_of(rows, agate.Date)
        expected = ["date", "date", "date"]
        for col_idx, expect in enumerate(expected):
            assert AthenaAdapter.convert_date_type(agate_table, col_idx) == expect
