import csv
import os
import posixpath as path
import re
import struct
import tempfile
from dataclasses import dataclass
from datetime import date, datetime
from functools import lru_cache
from multiprocessing.context import SpawnContext
from textwrap import dedent
from threading import Lock
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Dict,
    FrozenSet,
    Generator,
    Iterable,
    List,
    Optional,
    Set,
    Tuple,
    Type,
    Union,
)
from urllib.parse import urlparse
from uuid import uuid4

import agate
import mmh3
from botocore.exceptions import ClientError
from dbt_common.clients.agate_helper import table_from_rows
from dbt_common.contracts.constraints import ConstraintType
from dbt_common.exceptions import DbtRuntimeError
from mypy_boto3_athena.type_defs import DataCatalogTypeDef, GetWorkGroupOutputTypeDef
from mypy_boto3_glue.type_defs import (
    ColumnTypeDef,
    GetTableResponseTypeDef,
    TableInputTypeDef,
    TableTypeDef,
    TableVersionTypeDef,
)

from dbt.adapters.athena import AthenaConnectionManager
from dbt.adapters.athena.catalogs import (
    AthenaInfoSchemaCatalogIntegration,
    GlueCatalogIntegration,
    S3TablesCatalogIntegration,
)
from dbt.adapters.athena.column import AthenaColumn
from dbt.adapters.athena.config import get_boto3_config
from dbt.adapters.athena.connections import AthenaCursor, AthenaError
from dbt.adapters.athena.constants import (
    DEFAULT_GLUE_CATALOG,
    DEFAULT_INFO_SCHEMA_CATALOG,
    GLUE_CATALOG_TYPE,
    HIVE_TABLE_FORMAT,
    ICEBERG_TABLE_FORMAT,
    LOGGER,
    S3_TABLES_CATALOG_TYPE,
    S3_TABLES_GLUE_CATALOG_PREFIX,
)
from dbt.adapters.athena.exceptions import (
    S3LocationException,
    SnapshotMigrationRequired,
)
from dbt.adapters.athena.lakeformation import (
    LfGrantsConfig,
    LfPermissions,
    LfTagsConfig,
    LfTagsManager,
)
from dbt.adapters.athena.python_submissions import AthenaPythonJobHelper
from dbt.adapters.athena.relation import (
    AthenaRelation,
    AthenaSchemaSearchMap,
    TableType,
    get_table_type,
)
from dbt.adapters.athena.s3 import S3DataNaming
from dbt.adapters.athena.utils import (
    AthenaCatalogType,
    chunk_iterable,
    clean_sql_comment,
    ellipsis_comment,
    get_catalog_id,
    get_catalog_type,
    get_chunks,
    is_duckdb_engine_version,
    is_valid_table_parameter_key,
    stringify_table_parameter_value,
)
from dbt.adapters.base import ConstraintSupport, PythonJobHelper, available
from dbt.adapters.base.impl import AdapterConfig
from dbt.adapters.base.relation import BaseRelation, InformationSchema
from dbt.adapters.capability import (
    Capability,
    CapabilityDict,
    CapabilitySupport,
    Support,
)
from dbt.adapters.contracts.connection import AdapterResponse
from dbt.adapters.contracts.relation import RelationConfig
from dbt.adapters.sql import SQLAdapter


if TYPE_CHECKING:
    from dbt.adapters.catalogs import CatalogV2
    from mypy_boto3_glue.client import GlueClient

boto3_client_lock = Lock()

# Guard against older dbt-adapters that don't have Capability.CatalogsV2 yet.
# Remove once the dbt-adapters lower bound is bumped to the version that adds it.
_CATALOGS_V2_CAPABILITY = getattr(Capability, "CatalogsV2", None)  # type: ignore[attr-defined]


@dataclass
class AthenaConfig(AdapterConfig):
    """
    Database and relation-level configs.

    Args:
        work_group: Identifier of Athena workgroup.
        skip_workgroup_check: Indicates if the WorkGroup check (additional AWS call) can be skipped.
        s3_staging_dir: S3 location to store Athena query results and metadata.
        external_location: If set, the full S3 path in which the table will be saved.
        partitioned_by: An array list of columns by which the table will be partitioned.
        bucketed_by: An array list of columns to bucket data, ignored if using Iceberg.
        bucket_count: The number of buckets for bucketing your data, ignored if using Iceberg.
        table_type: The type of table, supports hive or iceberg.
        ha: If the table should be built using the high-availability method.
        format: The data format for the table. Supports ORC, PARQUET, AVRO, JSON, TEXTFILE.
        write_compression: The compression type to use for any storage format
            that allows compression to be specified.
        field_delimiter: Custom field delimiter, for when format is set to TEXTFILE.
        table_properties : Table properties to add to the table, valid for Iceberg only.
        native_drop:  Relation drop operations will be performed with SQL, not direct Glue API calls.
        seed_by_insert: default behaviour uploads seed data to S3.
        lf_tags_config: AWS lakeformation tags to associate with the table and columns.
        seed_s3_upload_args: Dictionary containing boto3 ExtraArgs when uploading to S3.
        partitions_limit: Maximum numbers of partitions when batching.
        force_batch: Skip creating the table as ctas and run the operation directly in batch insert mode.
        unique_tmp_table_suffix: Enforce the use of a unique id as tmp table suffix instead of __dbt_tmp.
        temp_schema: Define in which schema to create temporary tables used in incremental runs.
    """

    work_group: Optional[str] = None
    skip_workgroup_check: bool = False
    s3_staging_dir: Optional[str] = None
    external_location: Optional[str] = None
    partitioned_by: Optional[str] = None
    bucketed_by: Optional[str] = None
    bucket_count: Optional[str] = None
    table_type: str = "hive"
    ha: bool = False
    format: str = "parquet"
    write_compression: Optional[str] = None
    field_delimiter: Optional[str] = None
    table_properties: Optional[str] = None
    native_drop: Optional[str] = None
    seed_by_insert: bool = False
    lf_tags_config: Optional[Dict[str, Any]] = None
    seed_s3_upload_args: Optional[Dict[str, Any]] = None
    partitions_limit: Optional[int] = None
    force_batch: bool = False
    unique_tmp_table_suffix: bool = False
    temp_schema: Optional[str] = None


class AthenaAdapter(SQLAdapter):
    BATCH_CREATE_PARTITION_API_LIMIT = 100
    BATCH_DELETE_PARTITION_API_LIMIT = 25
    BATCH_DELETE_S3_OBJECTS_API_LIMIT = 1000
    PARTITION_PROCESSING_CHUNK_SIZE = 1000
    GET_PARTITIONS_API_EXPRESSION_MAX_LENGTH = 2048
    INTEGER_MAX_VALUE_32_BIT_SIGNED = 0x7FFFFFFF

    ConnectionManager = AthenaConnectionManager
    Relation = AthenaRelation
    AdapterSpecificConfigs = AthenaConfig
    Column = AthenaColumn

    quote_character: str = '"'  # Presto quote character

    # There is no such concept as constraints in Athena
    CONSTRAINT_SUPPORT = {
        ConstraintType.check: ConstraintSupport.NOT_SUPPORTED,
        ConstraintType.not_null: ConstraintSupport.NOT_SUPPORTED,
        ConstraintType.unique: ConstraintSupport.NOT_SUPPORTED,
        ConstraintType.primary_key: ConstraintSupport.NOT_SUPPORTED,
        ConstraintType.foreign_key: ConstraintSupport.NOT_SUPPORTED,
    }

    CATALOG_INTEGRATIONS = [
        GlueCatalogIntegration,
        S3TablesCatalogIntegration,
        AthenaInfoSchemaCatalogIntegration,
    ]

    _capabilities: CapabilityDict = CapabilityDict(
        {
            **(
                {_CATALOGS_V2_CAPABILITY: CapabilitySupport(support=Support.Full)}
                if _CATALOGS_V2_CAPABILITY is not None
                else {}
            ),
        }
    )

    # catalogs.yml v2 type -> the catalog_type expected by CATALOG_INTEGRATIONS.
    # Identity for Athena today (like BigQuery); the hook is the consistent place
    # to add aliases later (e.g. a future "sagemaker" -> "glue").
    _V2_TO_V1_TYPE: ClassVar[Dict[str, str]] = {
        GLUE_CATALOG_TYPE: GLUE_CATALOG_TYPE,
        S3_TABLES_CATALOG_TYPE: S3_TABLES_CATALOG_TYPE,
    }

    # catalogs.yml v2 table_format -> Athena's table_type. 'default' is the v2 spec's
    # non-Iceberg value; Athena calls the equivalent 'hive'.
    _V2_TABLE_FORMAT: ClassVar[Dict[str, str]] = {
        "default": HIVE_TABLE_FORMAT,
        "iceberg": ICEBERG_TABLE_FORMAT,
    }

    def __init__(self, config, mp_context: SpawnContext) -> None:
        super().__init__(config, mp_context)
        self._engine_version_lock = Lock()
        self._engine_version_detected = False
        self._engine_version: Optional[str] = None
        # Resolved once via STS and reused (the identity is stable for the run) so we don't
        # call GetCallerIdentity on every _get_data_catalog / relation lookup.
        self._aws_account_id: Optional[str] = None
        # Register the default catalogs so models can reference them by name and so
        # models without a catalog fall back to standard Hive behavior.
        # NOTE: "info_schema" and "glue" are therefore reserved names — a catalogs.yml
        # entry using either will raise DbtCatalogIntegrationAlreadyExistsError.
        self.add_catalog_integration(DEFAULT_INFO_SCHEMA_CATALOG)
        self.add_catalog_integration(DEFAULT_GLUE_CATALOG)

    @available
    def is_s3_tables_database(self, database: Optional[str]) -> bool:
        """Whether a relation's database is an S3 Tables (Glue federated) catalog.

        S3 Tables buckets surface in Glue/Athena as "s3tablescatalog/<bucket>". These
        catalogs manage their own storage and forbid direct S3 access and DDL such as
        RENAME, so materializations must special-case them.
        """
        if not database:
            return False
        return database.lower().startswith(f"{S3_TABLES_GLUE_CATALOG_PREFIX.lower()}/")

    def _v2_to_v1_type(self, catalog_type: str) -> str:
        return self._V2_TO_V1_TYPE.get(catalog_type, catalog_type)

    def _v2_table_format(self, catalog: "CatalogV2") -> str:
        table_format = catalog.table_format.value
        try:
            return self._V2_TABLE_FORMAT[table_format]
        except KeyError:
            raise DbtRuntimeError(
                f"Catalog '{catalog.name}' has unsupported table_format '{table_format}'. "
                f"Athena supports: {', '.join(sorted(self._V2_TABLE_FORMAT))}."
            )

    @classmethod
    def date_function(cls) -> str:
        return "now()"

    @classmethod
    def convert_text_type(cls, agate_table: agate.Table, col_idx: int) -> str:
        return "string"

    @classmethod
    def convert_number_type(cls, agate_table: agate.Table, col_idx: int) -> str:
        decimals = agate_table.aggregate(agate.MaxPrecision(col_idx))
        return "double" if decimals else "integer"

    @classmethod
    def convert_datetime_type(cls, agate_table: agate.Table, col_idx: int) -> str:
        return "timestamp"

    @available
    def add_lf_tags_to_database(self, relation: AthenaRelation) -> None:
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle
        if lf_tags := conn.credentials.lf_tags_database:
            config = LfTagsConfig(enabled=True, tags=lf_tags)
            with boto3_client_lock:
                lf_client = client.session.client(
                    "lakeformation",
                    client.region_name,
                    config=get_boto3_config(num_retries=creds.effective_num_retries),
                )
            manager = LfTagsManager(lf_client, relation, config)
            manager.process_lf_tags_database()
        else:
            LOGGER.debug(f"Lakeformation is disabled for {relation}")

    @available
    def add_lf_tags(self, relation: AthenaRelation, lf_tags_config: Dict[str, Any]) -> None:
        config = LfTagsConfig(**lf_tags_config)
        if config.enabled:
            conn = self.connections.get_thread_connection()
            creds = conn.credentials
            client = conn.handle
            with boto3_client_lock:
                lf_client = client.session.client(
                    "lakeformation",
                    client.region_name,
                    config=get_boto3_config(num_retries=creds.effective_num_retries),
                )
            manager = LfTagsManager(lf_client, relation, config)
            manager.process_lf_tags()
            return
        LOGGER.debug(f"Lakeformation is disabled for {relation}")

    @available
    def apply_lf_grants(self, relation: AthenaRelation, lf_grants_config: Dict[str, Any]) -> None:
        lf_config = LfGrantsConfig(**lf_grants_config)
        if lf_config.data_cell_filters.enabled:
            conn = self.connections.get_thread_connection()
            creds = conn.credentials
            client = conn.handle
            with boto3_client_lock:
                lf = client.session.client(
                    "lakeformation",
                    region_name=client.region_name,
                    config=get_boto3_config(num_retries=creds.effective_num_retries),
                )
            catalog = self._get_data_catalog(relation.database)  # type:ignore
            catalog_id = get_catalog_id(catalog)
            lf_permissions = LfPermissions(catalog_id, relation, lf)  # type: ignore
            lf_permissions.process_filters(lf_config)
            lf_permissions.process_permissions(lf_config)

    @lru_cache()
    def _get_work_group(self, work_group: str) -> GetWorkGroupOutputTypeDef:
        """
        helper function to cache the result of the get_work_group to avoid APIs throttling
        """
        LOGGER.debug("get_work_group for %s", work_group)
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle

        with boto3_client_lock:
            athena_client = client.session.client(
                "athena",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )

        return athena_client.get_work_group(WorkGroup=work_group)

    @available
    def is_work_group_output_location_enforced(self) -> bool:
        conn = self.connections.get_thread_connection()
        creds = conn.credentials

        if creds.work_group and not creds.skip_workgroup_check:
            work_group = self._get_work_group(creds.work_group)
            output_location = (
                work_group.get("WorkGroup", {})
                .get("Configuration", {})
                .get("ResultConfiguration", {})
                .get("OutputLocation", None)
            )

            output_location_enforced = (
                work_group.get("WorkGroup", {})
                .get("Configuration", {})
                .get("EnforceWorkGroupConfiguration", False)
            )

            return output_location is not None and output_location_enforced
        else:
            return False

    @available
    def get_engine_version(self) -> Optional[str]:
        """
        Returns the effective engine version that queries run on, e.g.
        "Athena engine version 3" or "DuckDB", or None when it can't be determined.

        The engine version is read from the work group ("primary" when none is
        configured), unless skip_workgroup_check is set. Otherwise, or when the work
        group can't be read, it is read from the execution of a probe query, unless
        skip_engine_version_probe is set.
        """
        with self._engine_version_lock:
            if not self._engine_version_detected:
                self._engine_version = self._detect_engine_version()
                self._engine_version_detected = True
            return self._engine_version

    def _detect_engine_version(self) -> Optional[str]:
        conn = self.connections.get_thread_connection()
        creds = conn.credentials

        if not creds.skip_workgroup_check:
            work_group_name = creds.work_group or "primary"
            try:
                work_group = self._get_work_group(work_group_name)
            except ClientError as e:
                LOGGER.debug(
                    f"Could not read the engine version of work group {work_group_name}: {e}"
                )
            else:
                engine_version = (
                    work_group.get("WorkGroup", {})
                    .get("Configuration", {})
                    .get("EngineVersion", {})
                    .get("EffectiveEngineVersion", None)
                )
                if engine_version:
                    return engine_version

        if not creds.skip_engine_version_probe:
            response, _ = self.execute("select 1")
            if response.query_id:
                return self._get_query_engine_version(response.query_id)

        LOGGER.warning(
            "Could not determine the Athena engine version, assuming Athena engine version 3. "
            "Unset skip_workgroup_check or skip_engine_version_probe to detect it."
        )
        return None

    def _get_query_engine_version(self, query_id: str) -> Optional[str]:
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle

        with boto3_client_lock:
            athena_client = client.session.client(
                "athena",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )

        query_execution = athena_client.get_query_execution(QueryExecutionId=query_id)
        return (
            query_execution.get("QueryExecution", {})
            .get("EngineVersion", {})
            .get("EffectiveEngineVersion", None)
        )

    @available
    def is_duckdb_engine(self) -> bool:
        return is_duckdb_engine_version(self.get_engine_version())

    def _s3_table_prefix(
        self, s3_data_dir: Optional[str], s3_tmp_table_dir: Optional[str], is_temporary_table: bool
    ) -> str:
        """
        Returns the root location for storing tables in S3.
        This is `s3_data_dir`, if set at the model level, the s3_data_dir of the connection if provided,
        and `s3_staging_dir/tables/` if nothing provided as data dir.
        We generate a value here even if `s3_data_dir` is not set,
        since creating a seed table requires a non-default location.

        When `s3_tmp_table_dir` is set, we use that as the root location for temporary tables.
        """
        conn = self.connections.get_thread_connection()
        creds = conn.credentials

        s3_tmp_table_dir = s3_tmp_table_dir or creds.s3_tmp_table_dir
        if s3_tmp_table_dir and is_temporary_table:
            return s3_tmp_table_dir

        if s3_data_dir is not None:
            return s3_data_dir
        return path.join(creds.s3_staging_dir, "tables")

    def _s3_data_naming(self, s3_data_naming: Optional[str]) -> S3DataNaming:
        """
        Returns the s3 data naming strategy if provided, otherwise the value from the connection.
        """
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        if s3_data_naming is not None:
            return S3DataNaming(s3_data_naming)

        return S3DataNaming(creds.s3_data_naming) or S3DataNaming.TABLE_UNIQUE

    @available
    def generate_s3_location(
        self,
        relation: AthenaRelation,
        s3_data_dir: Optional[str] = None,
        s3_data_naming: Optional[str] = None,
        s3_tmp_table_dir: Optional[str] = None,
        external_location: Optional[str] = None,
        is_temporary_table: bool = False,
    ) -> str:
        """
        Returns either a UUID or database/table prefix for storing a table,
        depending on the value of s3_table
        """
        if external_location and not is_temporary_table:
            return external_location.rstrip("/")
        s3_path_table_part = relation.s3_path_table_part or relation.identifier
        schema_name = relation.schema
        table_prefix = self._s3_table_prefix(s3_data_dir, s3_tmp_table_dir, is_temporary_table)

        mapping = {
            S3DataNaming.UNIQUE: path.join(table_prefix, str(uuid4())),
            S3DataNaming.TABLE: path.join(table_prefix, s3_path_table_part),  # type:ignore
            S3DataNaming.TABLE_UNIQUE: path.join(
                table_prefix, s3_path_table_part, str(uuid4())  # type:ignore
            ),
            S3DataNaming.SCHEMA_TABLE: path.join(
                table_prefix, schema_name, s3_path_table_part  # type:ignore
            ),
            S3DataNaming.SCHEMA_TABLE_UNIQUE: path.join(
                table_prefix, schema_name, s3_path_table_part, str(uuid4())  # type:ignore
            ),
        }

        return mapping[self._s3_data_naming(s3_data_naming)]

    @available
    def get_glue_table(self, relation: AthenaRelation) -> Optional[GetTableResponseTypeDef]:
        """
        Helper function to get a relation via Glue
        """
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle

        data_catalog = self._get_data_catalog(relation.database)  # type:ignore
        catalog_id = get_catalog_id(data_catalog)

        with boto3_client_lock:
            glue_client = client.session.client(
                "glue",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )

        try:
            table = glue_client.get_table(
                CatalogId=catalog_id, DatabaseName=relation.schema, Name=relation.identifier
            )
        except ClientError as e:
            if e.response["Error"]["Code"] == "EntityNotFoundException":
                LOGGER.debug(f"Table {relation.render()} does not exists - Ignoring")
                return None
            raise e
        return table

    @available
    def get_glue_table_type(self, relation: AthenaRelation) -> Optional[TableType]:
        """
        Get the table type of the relation from Glue
        """
        table = self.get_glue_table(relation)
        if not table:
            LOGGER.debug(f"Table {relation.render()} does not exist - Ignoring")
            return None

        return get_table_type(table["Table"])

    @available
    def get_glue_table_location(self, relation: AthenaRelation) -> Optional[str]:
        """
        Helper function to get location of a relation in S3.
        Will return None if the table does not exist or does not have a location (views)
        """
        table = self.get_glue_table(relation)
        if not table:
            LOGGER.debug(f"Table {relation.render()} does not exist - Ignoring")
            return None

        table_type = get_table_type(table["Table"])
        table_location = table["Table"].get("StorageDescriptor", {}).get("Location")
        if table_type.is_physical():
            if not table_location:
                raise S3LocationException(
                    f"Relation {relation.render()} is of type '{table_type.value}' which requires a location, "
                    f"but no location returned by Glue."
                )
            LOGGER.debug(f"{relation.render()} is stored in {table_location}")
            return str(table_location)
        return None

    @available
    def clean_up_partitions(
        self, relation: AthenaRelation, where_condition: Union[str, List[str]]
    ) -> None:
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle

        data_catalog = self._get_data_catalog(relation.database)  # type:ignore
        catalog_id = get_catalog_id(data_catalog)

        with boto3_client_lock:
            glue_client = client.session.client(
                "glue",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )

        where_conditions = (
            [where_condition] if isinstance(where_condition, str) else where_condition
        )

        def join_or_conditions(conditions: List[str]) -> str:
            return " or ".join(conditions)

        def get_partition_expressions() -> Generator[List[str], None, None]:
            current_chunk: List[str] = []
            for condition in where_conditions:
                condition_with_brackets = f"({condition})"
                if (
                    len(condition_with_brackets)
                    > AthenaAdapter.GET_PARTITIONS_API_EXPRESSION_MAX_LENGTH
                ):
                    raise DbtRuntimeError(
                        f"Partition condition exceeds the Glue API expression limit of "
                        f"{AthenaAdapter.GET_PARTITIONS_API_EXPRESSION_MAX_LENGTH} characters: "
                        f"'{condition_with_brackets[:100]}...'"
                    )
                if current_chunk and (
                    len(join_or_conditions(current_chunk + [condition_with_brackets]))
                    > AthenaAdapter.GET_PARTITIONS_API_EXPRESSION_MAX_LENGTH
                ):
                    yield current_chunk
                    current_chunk = []
                current_chunk.append(condition_with_brackets)
            if current_chunk:
                yield current_chunk

        def iter_partitions() -> Generator[Dict[str, Any], None, None]:
            paginator = glue_client.get_paginator("get_partitions")
            for expression_chunk in get_partition_expressions():
                expression = join_or_conditions(expression_chunk)
                partition_params = {
                    "CatalogId": catalog_id,
                    "DatabaseName": relation.schema,
                    "TableName": relation.identifier,
                    "Expression": expression,
                    "ExcludeColumnSchema": True,
                }
                for page in paginator.paginate(**partition_params):
                    yield from page.get("Partitions", [])

        def delete_partition_chunk(partitions):
            self.bulk_delete_from_s3([p["StorageDescriptor"]["Location"] for p in partitions])

            for glue_batch in get_chunks(
                partitions, AthenaAdapter.BATCH_DELETE_PARTITION_API_LIMIT
            ):
                response = glue_client.batch_delete_partition(
                    CatalogId=catalog_id,
                    DatabaseName=relation.schema,
                    TableName=relation.identifier,
                    PartitionsToDelete=[{"Values": p["Values"]} for p in glue_batch],
                )
                if errors := response.get("Errors"):
                    for err in errors:
                        LOGGER.error(
                            f"Failed to delete Glue partition: Values='{err['PartitionValues']}', "
                            f"Code='{err['ErrorDetail']['ErrorCode']}', "
                            f"Message='{err['ErrorDetail']['ErrorMessage']}'"
                        )
                    raise DbtRuntimeError(
                        f"Failed to delete {len(errors)} partition(s) from Glue table "
                        f"'{relation.schema}.{relation.identifier}'"
                    )

        for partition_params_chunk in chunk_iterable(
            iter_partitions(), AthenaAdapter.PARTITION_PROCESSING_CHUNK_SIZE
        ):
            delete_partition_chunk(partition_params_chunk)

    @available
    def clean_up_table(self, relation: AthenaRelation) -> None:
        # this check avoids issues for when the table location is an empty string
        # or when the table does not exist and table location is None
        if table_location := self.get_glue_table_location(relation):
            self.delete_from_s3(table_location)

    @available
    def generate_unique_temporary_table_suffix(self, suffix_initial: str = "__dbt_tmp") -> str:
        return f"{suffix_initial}_{str(uuid4()).replace('-', '_')}"

    def quote(self, identifier: str) -> str:  # type:ignore
        # An embedded quote character is doubled to keep the name a single identifier.
        quote_character = self.quote_character
        escaped = str(identifier).replace(quote_character, quote_character * 2)
        return f"{quote_character}{escaped}{quote_character}"

    @available
    def quote_seed_column(
        self, column: str, quote_config: Optional[bool], quote_character: Optional[str] = None
    ) -> str:
        if quote_character:
            old_value = self.quote_character
            object.__setattr__(self, "quote_character", quote_character)
            quoted_column = str(super().quote_seed_column(column, quote_config))
            object.__setattr__(self, "quote_character", old_value)
        else:
            quoted_column = str(super().quote_seed_column(column, quote_config))

        return quoted_column

    @available
    def upload_seed_to_s3(
        self,
        relation: AthenaRelation,
        table: agate.Table,
        s3_data_dir: Optional[str] = None,
        s3_data_naming: Optional[str] = None,
        external_location: Optional[str] = None,
        seed_s3_upload_args: Optional[Dict[str, Any]] = None,
    ) -> str:
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle

        # TODO: consider using the workgroup default location when configured
        s3_location = self.generate_s3_location(
            relation, s3_data_dir, s3_data_naming, external_location=external_location
        )
        bucket, prefix = self._parse_s3_path(s3_location)

        file_name = f"{relation.identifier}.csv"
        object_name = path.join(prefix, file_name)

        with boto3_client_lock:
            s3_client = client.session.client(
                "s3",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )
            # This ensures cross-platform support, tempfile.NamedTemporaryFile does not
            tmpfile = os.path.join(tempfile.gettempdir(), os.urandom(24).hex())
            table.to_csv(tmpfile, quoting=csv.QUOTE_NONNUMERIC)
            s3_client.upload_file(tmpfile, bucket, object_name, ExtraArgs=seed_s3_upload_args)
            os.remove(tmpfile)

        return str(s3_location)

    @available
    def delete_from_s3(self, s3_path: str) -> None:
        """
        Deletes files from s3 given a s3 path in the format: s3://my_bucket/prefix
        Additionally, parses the response from the s3 delete request and raises
        a DbtRuntimeError in case it included errors.
        """
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle
        bucket_name, prefix = self._parse_s3_path(s3_path)
        if self._s3_path_exists(bucket_name, prefix):
            s3_resource = client.session.resource(
                "s3",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )
            s3_bucket = s3_resource.Bucket(bucket_name)
            LOGGER.debug(
                f"Deleting table data: path='{s3_path}', bucket='{bucket_name}', prefix='{prefix}'"
            )
            response = s3_bucket.objects.filter(Prefix=prefix).delete()
            is_all_successful = True
            for res in response:
                if "Errors" in res:
                    for err in res["Errors"]:
                        is_all_successful = False
                        LOGGER.error(
                            "Failed to delete files: Key='{}', Code='{}', Message='{}', s3_bucket='{}'",
                            err["Key"],
                            err["Code"],
                            err["Message"],
                            bucket_name,
                        )
            if is_all_successful is False:
                raise DbtRuntimeError("Failed to delete files from S3.")
        else:
            LOGGER.debug("S3 path does not exist")

    def bulk_delete_from_s3(self, s3_paths: List[str]) -> None:
        if not s3_paths:
            LOGGER.debug("No S3 paths provided for deletion")
            return

        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle
        s3_resource = client.session.resource(
            "s3",
            region_name=client.region_name,
            config=get_boto3_config(num_retries=creds.effective_num_retries),
        )

        # Group paths by bucket to support partitions spread across multiple buckets
        paths_by_bucket: Dict[str, List[str]] = {}
        for s3_path in s3_paths:
            bucket, _ = self._parse_s3_path(s3_path)
            paths_by_bucket.setdefault(bucket, []).append(s3_path)

        def filter_objects_by_prefixes(
            s3_bucket: Any, bucket_paths: List[str]
        ) -> Generator[Any, None, None]:
            for s3_path in bucket_paths:
                LOGGER.debug(f"Listing files for deletion: {s3_path}")
                _, prefix = self._parse_s3_path(s3_path)
                yield from s3_bucket.objects.filter(Prefix=prefix)

        def chunk_object_keys(objects_iter) -> Generator[List[Dict[str, str]], None, None]:
            chunk = []
            for obj in objects_iter:
                chunk.append({"Key": obj.key})
                if len(chunk) >= AthenaAdapter.BATCH_DELETE_S3_OBJECTS_API_LIMIT:
                    yield chunk
                    chunk = []
            if chunk:
                yield chunk

        for bucket_name, bucket_paths in paths_by_bucket.items():
            s3_bucket = s3_resource.Bucket(bucket_name)
            for object_keys in chunk_object_keys(
                filter_objects_by_prefixes(s3_bucket, bucket_paths)
            ):
                if object_keys:
                    LOGGER.debug(f"Calling delete_objects for {len(object_keys)} objects")
                    response = s3_bucket.delete_objects(Delete={"Objects": object_keys})
                    deleted_count = len(response.get("Deleted", []))
                    error_count = len(response.get("Errors", []))
                    LOGGER.debug(
                        f"delete_objects result: {deleted_count} deleted, {error_count} errors"
                    )
                    if errors := response.get("Errors"):
                        for err in errors:
                            LOGGER.error(
                                f"Failed to delete S3 object: Key='{err['Key']}', "
                                f"Code='{err['Code']}', Message='{err['Message']}', "
                                f"Bucket='{bucket_name}'"
                            )
                        raise DbtRuntimeError(
                            f"Failed to delete {len(errors)} object(s) from S3 bucket '{bucket_name}'"
                        )

    @staticmethod
    def _parse_s3_path(s3_path: str) -> Tuple[str, str]:
        """
        Parses and splits a s3 path into bucket name and prefix.
        This assumes that s3_path is a prefix instead of a URI. It adds a
        trailing slash to the prefix, if there is none.
        """
        o = urlparse(s3_path, allow_fragments=False)
        bucket_name = o.netloc
        prefix = o.path.lstrip("/").rstrip("/") + "/"
        return bucket_name, prefix

    def _s3_path_exists(self, s3_bucket: str, s3_prefix: str) -> bool:
        """Checks whether a given s3 path exists."""
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle
        with boto3_client_lock:
            s3_client = client.session.client(
                "s3",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )
        response = s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=s3_prefix)
        return True if "Contents" in response else False

    def _get_one_table_for_catalog(
        self, table: TableTypeDef, database: str
    ) -> List[Dict[str, Any]]:
        table_catalog = {
            "table_database": database,
            "table_schema": table["DatabaseName"],
            "table_name": table["Name"],
            "table_type": get_table_type(table).value,
            "table_comment": table.get("Parameters", {}).get(
                "comment", table.get("Description", "")
            ),
        }
        return [
            {
                **table_catalog,
                **{
                    "column_name": col["Name"],
                    "column_index": idx,
                    "column_type": col["Type"],
                    "column_comment": col.get("Comment", ""),
                },
            }
            for idx, col in enumerate(
                table["StorageDescriptor"]["Columns"] + table.get("PartitionKeys", [])
            )
            if self._is_current_column(col)
        ]

    @staticmethod
    def _get_one_table_for_non_glue_catalog(
        table: TableTypeDef, schema: str, database: str
    ) -> List[Dict[str, Any]]:
        table_catalog = {
            "table_database": database,
            "table_schema": schema,
            "table_name": table["Name"],
            "table_type": get_table_type(table).value,
            "table_comment": table.get("Parameters", {}).get("comment", ""),
        }
        return [
            {
                **table_catalog,
                **{
                    "column_name": col["Name"],
                    "column_index": idx,
                    "column_type": col["Type"],
                    "column_comment": col.get("Comment", ""),
                },
            }
            # TODO: review this code part as TableTypeDef class does not contain "Columns" attribute
            for idx, col in enumerate(table["Columns"] + table.get("PartitionKeys", []))
        ]

    def _get_one_catalog(
        self,
        information_schema: InformationSchema,
        schemas: Set[str],
        used_schemas: FrozenSet[Tuple[str, str]],
    ) -> agate.Table:
        """
        This function is invoked by Adapter.get_catalog for each schema.
        """
        data_catalog = self._get_data_catalog(information_schema.database)  # type:ignore
        data_catalog_type = get_catalog_type(data_catalog)

        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle
        if data_catalog_type == AthenaCatalogType.GLUE:
            with boto3_client_lock:
                glue_client = client.session.client(
                    "glue",
                    region_name=client.region_name,
                    config=get_boto3_config(num_retries=creds.effective_num_retries),
                )

            catalog = []
            paginator = glue_client.get_paginator("get_tables")
            for schema in schemas:
                kwargs = {
                    "DatabaseName": schema,
                    "MaxResults": 100,
                }
                # If the catalog is `awsdatacatalog` we don't need to pass CatalogId as boto3
                # infers it from the account Id.
                catalog_id = get_catalog_id(data_catalog)
                if catalog_id:
                    kwargs["CatalogId"] = catalog_id

                for page in paginator.paginate(**kwargs):
                    for table in page["TableList"]:
                        catalog.extend(
                            self._get_one_table_for_catalog(
                                table, information_schema.database  # type:ignore
                            )
                        )
            table = agate.Table.from_object(catalog)
        else:
            with boto3_client_lock:
                athena_client = client.session.client(
                    "athena",
                    region_name=client.region_name,
                    config=get_boto3_config(num_retries=creds.effective_num_retries),
                )

            catalog = []
            for schema in schemas:
                kwargs = {
                    "CatalogName": information_schema.database,
                    "DatabaseName": schema,
                    "MaxResults": 50,
                }
                while True:
                    response = athena_client.list_table_metadata(**kwargs)
                    for table in response["TableMetadataList"]:
                        catalog.extend(
                            self._get_one_table_for_non_glue_catalog(
                                table, schema, information_schema.database  # type:ignore
                            )
                        )
                    next_token = response.get("NextToken")
                    if not next_token:
                        break
                    kwargs["NextToken"] = next_token
            table = agate.Table.from_object(catalog)

        return self._catalog_filter_table(table, used_schemas)

    def _get_catalog_schemas(  # type:ignore
        self, relation_configs: Iterable[RelationConfig]
    ) -> AthenaSchemaSearchMap:
        """
        Get the schemas from the catalog.
        It's called by the `get_catalog` method.
        """
        info_schema_name_map = AthenaSchemaSearchMap()
        for relation_config in relation_configs:
            relation = self.Relation.create_from(
                quoting=self.config, relation_config=relation_config
            )
            info_schema_name_map.add(relation)
        return info_schema_name_map

    def _get_aws_account_id(self) -> str:
        """Return the AWS account id, resolved once via STS and cached for the adapter.

        Used to build Glue CatalogIds for the default (`awsdatacatalog`) and S3 Tables
        federated catalogs. The identity is stable for the run, so this avoids a
        GetCallerIdentity call on every relation lookup.
        """
        account_id = self._aws_account_id
        if account_id is None:
            conn = self.connections.get_thread_connection()
            creds = conn.credentials
            client = conn.handle
            with boto3_client_lock:
                account_id = self._aws_account_id
                if account_id is None:
                    sts = client.session.client(
                        "sts",
                        region_name=client.region_name,
                        config=get_boto3_config(num_retries=creds.effective_num_retries),
                    )
                    account_id = sts.get_caller_identity()["Account"]
                    self._aws_account_id = account_id
        return account_id

    def _get_data_catalog(self, database: str) -> Optional[DataCatalogTypeDef]:
        if database:
            conn = self.connections.get_thread_connection()
            creds = conn.credentials
            client = conn.handle
            # awsdatacatalog is the default Glue catalog; S3 Tables buckets surface as
            # nested Glue federated catalogs named "s3tablescatalog/<bucket>". Both are
            # Glue-backed but are not registered as Athena DataCatalogs, so we build the
            # descriptor directly instead of calling athena.get_data_catalog (which 404s).
            if database.lower() == "awsdatacatalog" or self.is_s3_tables_database(database):
                account_id = self._get_aws_account_id()
                # Default Glue catalog uses the bare account id; nested federated catalogs
                # (S3 Tables) require "<account-id>:<catalog-path>" as the Glue CatalogId.
                if database.lower() == "awsdatacatalog":
                    catalog_id = account_id
                else:
                    catalog_id = f"{account_id}:{database}"
                return {"Name": database, "Type": "GLUE", "Parameters": {"catalog-id": catalog_id}}
            with boto3_client_lock:
                athena = client.session.client(
                    "athena",
                    region_name=client.region_name,
                    config=get_boto3_config(num_retries=creds.effective_num_retries),
                )
            return athena.get_data_catalog(Name=database)["DataCatalog"]
        return None

    @available
    def list_relations_without_caching(
        self, schema_relation: AthenaRelation
    ) -> List[BaseRelation]:
        data_catalog = self._get_data_catalog(schema_relation.database)  # type:ignore
        if data_catalog and data_catalog["Type"] != "GLUE":
            # For non-Glue Data Catalogs, use the original Athena query against INFORMATION_SCHEMA approach
            return super().list_relations_without_caching(schema_relation)

        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle
        with boto3_client_lock:
            glue_client = client.session.client(
                "glue",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )

        kwargs = {
            "DatabaseName": schema_relation.schema,
        }
        if catalog_id := get_catalog_id(data_catalog):
            kwargs["CatalogId"] = catalog_id
        paginator = glue_client.get_paginator("get_tables")
        try:
            tables = paginator.paginate(**kwargs).build_full_result().get("TableList")
        except ClientError as e:
            # don't error out when schema doesn't exist
            # this allows dbt to create and manage schemas/databases
            if e.response["Error"]["Code"] == "EntityNotFoundException":
                LOGGER.debug(f"Schema '{schema_relation.schema}' does not exist - Ignoring: {e}")
                return []
            else:
                raise e

        relations: List[BaseRelation] = []
        quote_policy = {"database": True, "schema": True, "identifier": True}
        for table in tables:
            if "TableType" not in table:
                LOGGER.info(f"Table '{table['Name']}' has no TableType attribute - Ignoring")
                continue
            _type = table["TableType"]
            _detailed_table_type = table.get("Parameters", {}).get("table_type", "")
            if _type == "VIRTUAL_VIEW":
                _type = self.Relation.View
            else:
                _type = self.Relation.Table

            relations.append(
                self.Relation.create(
                    schema=schema_relation.schema,
                    database=schema_relation.database,
                    identifier=table["Name"],
                    quote_policy=quote_policy,
                    type=_type,
                    detailed_table_type=_detailed_table_type,
                )
            )
        return relations

    def _get_one_catalog_by_relations(
        self,
        information_schema: InformationSchema,
        relations: List[AthenaRelation],
        used_schemas: FrozenSet[Tuple[str, str]],
    ) -> "agate.Table":
        """
        Overwrite of _get_one_catalog_by_relations for Athena, in order to use glue apis.
        This function is invoked by Adapter.get_catalog_by_relations.
        """
        _table_definitions = []
        for _rel in relations:
            glue_table_definition = self.get_glue_table(_rel)
            if glue_table_definition:
                _table_definition = self._get_one_table_for_catalog(
                    glue_table_definition["Table"], _rel.database  # type:ignore
                )
                _table_definitions.extend(_table_definition)
        table = agate.Table.from_object(_table_definitions)
        # picked from _catalog_filter_table, force database + schema to be strings
        return table_from_rows(
            table.rows,
            table.column_names,
            text_only_columns=["table_database", "table_schema", "table_name"],
        )

    @available
    def swap_iceberg_table(
        self, src_relation: AthenaRelation, target_relation: AthenaRelation
    ) -> None:
        """
        Replace an Iceberg table with another Iceberg table by pointing the target's Glue
        table at the source's metadata, then removing the source's Glue table and the
        target's old data.

        This is used on engines that can't rename Iceberg tables, like the DuckDB engine.
        The Glue update is conditional on the target's Glue table version, so a concurrent
        commit to the target makes it fail instead of being overwritten.
        """
        for relation in (src_relation, target_relation):
            if self.is_s3_tables_database(relation.database):
                raise DbtRuntimeError(
                    f"{relation.render()} is in an S3 Tables catalog, which doesn't support "
                    "swapping tables"
                )

        src_table = self._get_glue_table_or_raise(src_relation)
        target_table = self._get_glue_table_or_raise(target_relation)

        for relation, table in ((src_relation, src_table), (target_relation, target_table)):
            if table.get("Parameters", {}).get("table_type", "").lower() != "iceberg":
                raise DbtRuntimeError(f"{relation.render()} is not an Iceberg table")

        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle

        src_catalog_id = get_catalog_id(self._get_data_catalog(src_relation.database))  # type: ignore
        target_catalog_id = get_catalog_id(
            self._get_data_catalog(target_relation.database)  # type: ignore
        )

        with boto3_client_lock:
            glue_client = client.session.client(
                "glue",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )

        old_location = target_table.get("StorageDescriptor", {}).get("Location")
        new_location = src_table.get("StorageDescriptor", {}).get("Location")

        table_input: TableInputTypeDef = {
            "Name": target_relation.identifier,
            "StorageDescriptor": src_table["StorageDescriptor"],
            "PartitionKeys": src_table.get("PartitionKeys", []),
            "TableType": src_table["TableType"],
            "Parameters": src_table["Parameters"],
        }
        for key in ("Description", "Owner", "Retention"):
            if key in target_table:
                table_input[key] = target_table[key]  # type: ignore[literal-required]
        update_args: Dict[str, Any] = {}
        if "VersionId" in target_table:
            update_args["VersionId"] = target_table["VersionId"]
        glue_client.update_table(
            CatalogId=target_catalog_id,
            DatabaseName=target_relation.schema,
            TableInput=table_input,
            **update_args,
        )
        LOGGER.debug(
            f"Iceberg table {target_relation.render()} swapped with the content of "
            f"{src_relation.render()}"
        )

        # the source table's data now belongs to the target table, only remove its Glue table
        try:
            glue_client.delete_table(
                CatalogId=src_catalog_id,
                DatabaseName=src_relation.schema,
                Name=src_relation.identifier,
            )
        except Exception as e:
            raise DbtRuntimeError(
                f"{target_relation.render()} was swapped with {src_relation.render()}, but "
                f"removing {src_relation.render()} from the Glue catalog failed. It now shares "
                f"its data with {target_relation.render()}: remove it from the Glue catalog "
                f"only, without deleting its data. Error: {e}"
            ) from e

        if old_location and new_location:
            if not self._s3_locations_overlap(old_location, new_location):
                self.delete_from_s3(old_location)
            elif old_location.rstrip("/") != new_location.rstrip("/"):
                LOGGER.warning(
                    f"The old data of {target_relation.render()} at {old_location} was not "
                    f"deleted, because its location overlaps the new location {new_location}"
                )

    def _get_glue_table_or_raise(self, relation: AthenaRelation) -> TableTypeDef:
        table = self.get_glue_table(relation)
        if not table:
            raise DbtRuntimeError(f"{relation.render()} was not found in the Glue catalog")
        return table["Table"]

    @staticmethod
    def _s3_locations_overlap(location: str, other_location: str) -> bool:
        location = location.rstrip("/") + "/"
        other_location = other_location.rstrip("/") + "/"
        return location.startswith(other_location) or other_location.startswith(location)

    @available
    def shares_data_with(self, relation: AthenaRelation, other_relation: AthenaRelation) -> bool:
        """
        Whether the data of a relation overlaps the data of another relation in S3, so that
        deleting the data of one deletes data of the other.
        """
        table_response = self.get_glue_table(relation)
        other_table_response = self.get_glue_table(other_relation)
        if not table_response or not other_table_response:
            return False

        def locations(table: TableTypeDef) -> List[str]:
            location = table.get("StorageDescriptor", {}).get("Location")
            metadata_location = table.get("Parameters", {}).get("metadata_location")
            return [loc for loc in (location, metadata_location) if loc]

        return any(
            self._s3_locations_overlap(location, other_location)
            for location in locations(table_response["Table"])
            for other_location in locations(other_table_response["Table"])
        )

    @available
    def swap_table(self, src_relation: AthenaRelation, target_relation: AthenaRelation) -> None:
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle

        data_catalog = self._get_data_catalog(src_relation.database)  # type:ignore
        src_catalog_id = get_catalog_id(data_catalog)

        with boto3_client_lock:
            glue_client = client.session.client(
                "glue",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )

        src_table = glue_client.get_table(
            CatalogId=src_catalog_id,
            DatabaseName=src_relation.schema,
            Name=src_relation.identifier,
        ).get("Table")

        src_table_get_partitions_paginator = glue_client.get_paginator("get_partitions")
        src_table_partitions_result = src_table_get_partitions_paginator.paginate(
            **{
                "CatalogId": src_catalog_id,
                "DatabaseName": src_relation.schema,
                "TableName": src_relation.identifier,
            }
        )
        src_table_partitions = src_table_partitions_result.build_full_result().get("Partitions")

        data_catalog = self._get_data_catalog(src_relation.database)  # type:ignore
        target_catalog_id = get_catalog_id(data_catalog)

        target_get_partitions_paginator = glue_client.get_paginator("get_partitions")
        target_table_partitions_result = target_get_partitions_paginator.paginate(
            **{
                "CatalogId": target_catalog_id,
                "DatabaseName": target_relation.schema,
                "TableName": target_relation.identifier,
            }
        )
        target_table_partitions = target_table_partitions_result.build_full_result().get(
            "Partitions"
        )

        target_table_version = {
            "Name": target_relation.identifier,
            "StorageDescriptor": src_table["StorageDescriptor"],
            "PartitionKeys": src_table["PartitionKeys"],
            "TableType": src_table["TableType"],
            "Parameters": src_table["Parameters"],
            "Description": src_table.get("Description", ""),
        }

        # perform a table swap
        glue_client.update_table(
            CatalogId=target_catalog_id,
            DatabaseName=target_relation.schema,
            TableInput=target_table_version,
        )
        LOGGER.debug(
            f"Table {target_relation.render()} swapped with the content of {src_relation.render()}"
        )

        # we delete the target table partitions in any case
        # if source table has partitions we need to delete and add partitions
        # it source table hasn't any partitions we need to delete target table partitions
        if target_table_partitions:
            for partition_batch in get_chunks(
                target_table_partitions, AthenaAdapter.BATCH_DELETE_PARTITION_API_LIMIT
            ):
                glue_client.batch_delete_partition(
                    CatalogId=target_catalog_id,
                    DatabaseName=target_relation.schema,
                    TableName=target_relation.identifier,
                    PartitionsToDelete=[
                        {"Values": partition["Values"]} for partition in partition_batch
                    ],
                )

        if src_table_partitions:
            for partition_batch in get_chunks(
                src_table_partitions, AthenaAdapter.BATCH_CREATE_PARTITION_API_LIMIT
            ):
                glue_client.batch_create_partition(
                    CatalogId=target_catalog_id,
                    DatabaseName=target_relation.schema,
                    TableName=target_relation.identifier,
                    PartitionInputList=[
                        {
                            "Values": partition["Values"],
                            "StorageDescriptor": partition["StorageDescriptor"],
                            "Parameters": partition["Parameters"],
                        }
                        for partition in partition_batch
                    ],
                )

    def _get_glue_table_versions_to_expire(
        self, relation: AthenaRelation, to_keep: int
    ) -> List[TableVersionTypeDef]:
        """
        Given a table and the amount of its version to keep, it returns the versions to delete
        """
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle

        with boto3_client_lock:
            glue_client = client.session.client(
                "glue",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )

        paginator = glue_client.get_paginator("get_table_versions")
        response_iterator = paginator.paginate(
            **{
                "DatabaseName": relation.schema,
                "TableName": relation.identifier,
            }
        )
        table_versions = response_iterator.build_full_result().get("TableVersions")
        LOGGER.debug(f"Total table versions: {[v['VersionId'] for v in table_versions]}")
        table_versions_ordered = sorted(
            table_versions, key=lambda i: int(i["Table"]["VersionId"]), reverse=True
        )
        return table_versions_ordered[int(to_keep) :]

    @available
    def expire_glue_table_versions(
        self, relation: AthenaRelation, to_keep: int, delete_s3: bool
    ) -> List[str]:
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle

        data_catalog = self._get_data_catalog(relation.database)  # type:ignore
        catalog_id = get_catalog_id(data_catalog)

        with boto3_client_lock:
            glue_client = client.session.client(
                "glue",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )

        versions_to_delete = self._get_glue_table_versions_to_expire(relation, to_keep)
        LOGGER.debug(f"Versions to delete: {[v['VersionId'] for v in versions_to_delete]}")

        deleted_versions = []
        for v in versions_to_delete:
            version = v["Table"]["VersionId"]
            location = v["Table"]["StorageDescriptor"]["Location"]
            try:
                glue_client.delete_table_version(
                    CatalogId=catalog_id,
                    DatabaseName=relation.schema,
                    TableName=relation.identifier,
                    VersionId=str(version),
                )
                deleted_versions.append(version)
                LOGGER.debug(f"Deleted version {version} of table {relation.render()} ")
                if delete_s3:
                    self.delete_from_s3(location)
                    LOGGER.debug(f"{location} was deleted")
            except Exception as err:
                LOGGER.debug(
                    f"There was an error when expiring table version {version} with error: {err}"
                )
        return deleted_versions

    @available
    def persist_docs_to_glue(
        self,
        relation: AthenaRelation,
        model: Dict[str, Any],
        persist_relation_docs: bool = False,
        persist_column_docs: bool = False,
        skip_archive_table_version: bool = False,
    ) -> None:
        """Save model/columns description to Glue Table metadata.

        :param relation: Relation we are performing the docs persist
        :param model: The dbt model definition as a dict
        :param persist_relation_docs: Flag indicating whether we want to persist the model description as glue table
            description
        :param persist_column_docs: Flag indicating whether we want to persist column description as glue column
            description
        :param skip_archive_table_version: if True, current table version will not be archived before creating new one.
            The purpose is to avoid creating redundant table version if it already was created during the same dbt run
            after CREATE OR REPLACE VIEW or ALTER TABLE statements.
            Every dbt run should create not more than one table version.
        """
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle

        data_catalog = self._get_data_catalog(relation.database)  # type:ignore
        catalog_id = get_catalog_id(data_catalog)

        with boto3_client_lock:
            glue_client = client.session.client(
                "glue",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )

        # By default, there is no need to update Glue Table
        need_to_update_table = False
        # Get Table from Glue
        table = glue_client.get_table(
            CatalogId=catalog_id, DatabaseName=relation.schema, Name=relation.name
        )["Table"]
        # Prepare new version of Glue Table picking up significant fields
        table_input = self._get_table_input(table)
        table_parameters = table_input["Parameters"]

        # Update table description
        if persist_relation_docs:
            # Prepare dbt description
            clean_table_description = ellipsis_comment(
                clean_sql_comment(model["description"]), 2048
            )
            # Get current description from Glue
            glue_table_description = table.get("Description", "")
            # Get current description parameter from Glue
            glue_table_comment = table["Parameters"].get("comment", "")
            # Check that description is already attached to Glue table
            if (
                clean_table_description != glue_table_description
                or clean_table_description != glue_table_comment
            ):
                need_to_update_table = True
            # Save dbt description
            table_input["Description"] = clean_table_description
            table_parameters["comment"] = clean_table_description

            # Get dbt model meta if available
            meta: Dict[str, Any] = model.get("config", {}).get("meta", {})
            # Add some of dbt model config fields as table meta
            meta["unique_id"] = model.get("unique_id")
            meta["materialized"] = model.get("config", {}).get("materialized")
            # Add dbt project metadata to table meta
            meta["dbt_project_name"] = self.config.project_name
            meta["dbt_project_version"] = self.config.version
            # Prepare meta values for table properties and check if update is required
            for meta_key, meta_value_raw in meta.items():
                if is_valid_table_parameter_key(meta_key):
                    meta_value = stringify_table_parameter_value(meta_value_raw)
                    if meta_value is not None:
                        # Check that meta value is already attached to Glue table
                        current_meta_value: Optional[str] = table_parameters.get(meta_key)
                        if current_meta_value is None or current_meta_value != meta_value:
                            need_to_update_table = True
                        # Save Glue table parameter
                        table_parameters[meta_key] = meta_value
                    else:
                        LOGGER.warning(
                            f"Meta value for key '{meta_key}' is not supported and will be ignored"
                        )
                else:
                    LOGGER.warning(f"Meta key '{meta_key}' is not supported and will be ignored")

        # Update column comments
        if persist_column_docs:
            # Process every column
            for col_obj in table_input["StorageDescriptor"]["Columns"]:
                # Get column description from dbt
                col_name = col_obj["Name"]
                if col_name in model["columns"]:
                    col_comment = model["columns"][col_name]["description"]
                    # Prepare column description from dbt
                    clean_col_comment = ellipsis_comment(clean_sql_comment(col_comment), 255)
                    # Get current column comment from Glue
                    glue_col_comment = col_obj.get("Comment", "")
                    # Check that column description is already attached to Glue table
                    if glue_col_comment != clean_col_comment:
                        need_to_update_table = True
                    # Save column description from dbt
                    col_obj["Comment"] = clean_col_comment

                    # Get dbt model column meta if available
                    col_meta: Dict[str, Any] = model["columns"][col_name].get("meta", {})
                    # Add empty Parameters dictionary if not present
                    if col_meta and "Parameters" not in col_obj.keys():
                        col_obj["Parameters"] = {}
                    # Prepare meta values for column properties and check if update is required
                    for meta_key, meta_value_raw in col_meta.items():
                        if is_valid_table_parameter_key(meta_key):
                            meta_value = stringify_table_parameter_value(meta_value_raw)
                            if meta_value is not None:
                                # Check if meta value is already attached to Glue column
                                col_current_meta_value: Optional[str] = col_obj["Parameters"].get(
                                    meta_key
                                )
                                if (
                                    col_current_meta_value is None
                                    or col_current_meta_value != meta_value
                                ):
                                    need_to_update_table = True
                                # Save Glue column parameter
                                col_obj["Parameters"][meta_key] = meta_value
                            else:
                                LOGGER.warning(
                                    f"Column meta value for key '{meta_key}' is not supported and will be ignored"
                                )
                        else:
                            LOGGER.warning(
                                f"Column meta key '{meta_key}' is not supported and will be ignored"
                            )

        # Update Glue Table only if table/column description is modified.
        # It prevents redundant schema version creating after incremental runs.
        if need_to_update_table:
            table_input["Parameters"] = table_parameters
            glue_client.update_table(
                CatalogId=catalog_id,
                DatabaseName=relation.schema,
                TableInput=table_input,
                SkipArchive=skip_archive_table_version,
            )

    def generate_python_submission_response(self, submission_result: Any) -> AdapterResponse:
        if not submission_result:
            return AdapterResponse(_message="ERROR")
        return AdapterResponse(_message="OK")

    @property
    def default_python_submission_method(self) -> str:
        return "athena_helper"

    @property
    def python_submission_helpers(self) -> Dict[str, Type[PythonJobHelper]]:
        return {"athena_helper": AthenaPythonJobHelper}

    @available
    def list_schemas(self, database: str) -> List[str]:
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle

        with boto3_client_lock:
            glue_client = client.session.client(
                "glue",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )

        paginator = glue_client.get_paginator("get_databases")
        result = []
        for page in paginator.paginate():
            result.extend([schema["Name"] for schema in page["DatabaseList"]])
        return result

    @available.parse(lambda *a, **k: False)
    def check_schema_exists(self, database: str, schema: str) -> bool:
        """
        Check if a schema exists using the Glue GetDatabase API.

        This avoids the default SQL-based implementation which would trigger
        Athena's StartQueryExecution, requiring unnecessary IAM permissions.
        For non-Glue data catalogs, falls back to the default SQL-based implementation.
        """
        data_catalog = self._get_data_catalog(database)
        if data_catalog and data_catalog["Type"] != "GLUE":
            return super().check_schema_exists(database, schema)

        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle
        catalog_id = get_catalog_id(data_catalog)

        with boto3_client_lock:
            glue_client = client.session.client(
                "glue",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )

        try:
            kwargs: Dict[str, str] = {"Name": schema}
            if catalog_id:
                kwargs["CatalogId"] = catalog_id
            response = glue_client.get_database(**kwargs)
            LOGGER.debug(f"Glue GetDatabase response for schema '{schema}': {response}")
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] == "EntityNotFoundException":
                return False
            raise e

    @staticmethod
    def _is_current_column(col: ColumnTypeDef) -> bool:
        """
        Check if a column is explicitly set as not current. If not, it is considered as current.
        """
        return bool(col.get("Parameters", {}).get("iceberg.field.current") != "false")

    @available
    def get_columns_in_relation(self, relation: AthenaRelation) -> List[AthenaColumn]:
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle

        data_catalog = self._get_data_catalog(relation.database)  # type:ignore
        catalog_id = get_catalog_id(data_catalog)

        with boto3_client_lock:
            glue_client = client.session.client(
                "glue",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )

        get_table_kwargs = dict(
            DatabaseName=relation.schema,
            Name=relation.identifier,
        )
        if catalog_id:
            get_table_kwargs["CatalogId"] = catalog_id

        try:
            table = glue_client.get_table(**get_table_kwargs)["Table"]
        except ClientError as e:
            if e.response["Error"]["Code"] == "EntityNotFoundException":
                LOGGER.debug("table not exist, catching the error")
                return []
            else:
                LOGGER.error(e)
                raise e

        table_type = get_table_type(table)

        columns = [c for c in table["StorageDescriptor"]["Columns"] if self._is_current_column(c)]
        partition_keys = table.get("PartitionKeys", [])

        LOGGER.debug(f"Columns in relation {relation.identifier}: {columns + partition_keys}")

        return [
            AthenaColumn(column=c["Name"], dtype=c["Type"], table_type=table_type)
            for c in columns + partition_keys
        ]

    @available
    def delete_from_glue_catalog(self, relation: AthenaRelation) -> None:
        schema_name = relation.schema
        table_name = relation.identifier

        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle

        data_catalog = self._get_data_catalog(relation.database)  # type:ignore
        catalog_id = get_catalog_id(data_catalog)

        with boto3_client_lock:
            glue_client = client.session.client(
                "glue",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )

        try:
            glue_client.delete_table(
                CatalogId=catalog_id, DatabaseName=schema_name, Name=table_name
            )
            LOGGER.debug(f"Deleted table from glue catalog: {relation.render()}")
        except ClientError as e:
            if e.response["Error"]["Code"] == "EntityNotFoundException":
                LOGGER.debug(
                    f"Table {relation.render()} does not exist and will not be deleted, ignoring"
                )
            else:
                LOGGER.error(e)
                raise e

    @available
    def drop_glue_database(self, database_name: str, catalog_name: str = "awsdatacatalog") -> None:
        conn = self.connections.get_thread_connection()
        creds = conn.credentials
        client = conn.handle
        catalog = self._get_data_catalog(catalog_name)
        catalog_id = get_catalog_id(catalog)

        with boto3_client_lock:
            glue_client: GlueClient = client.session.client(
                "glue",
                region_name=client.region_name,
                config=get_boto3_config(num_retries=creds.effective_num_retries),
            )
            glue_client.delete_database(Name=database_name, CatalogId=catalog_id)
            LOGGER.debug(f"Glue database successfully deleted: {catalog_name}.{database_name}")

    @available.parse_none
    def valid_snapshot_target(self, relation: BaseRelation) -> None:
        """Log an error to help developers migrate to the new snapshot logic"""
        super().valid_snapshot_target(relation)
        columns = self.get_columns_in_relation(relation)
        names = {c.name.lower() for c in columns}

        table_columns = [
            col for col in names if not col.startswith("dbt_") and col != "is_current_record"
        ]

        if "dbt_unique_key" in names:
            sql = self._generate_snapshot_migration_sql(
                relation=relation, table_columns=table_columns
            )
            msg = (
                f"{'!' * 90}\n"
                "The snapshot logic of dbt-athena has changed in an incompatible way to be more consistent "
                "with the dbt-core implementation.\nYou will need to migrate your existing snapshot tables to be "
                "able to keep using them with the latest dbt-athena version.\nYou can find more information "
                "in the release notes:\nhttps://github.com/dbt-athena/dbt-athena/releases\n"
                f"{'!' * 90}\n\n"
                "You can use the example query below as a baseline to perform the migration:\n\n"
                f"{'-' * 90}\n"
                f"{sql}\n"
                f"{'-' * 90}\n\n"
            )
            LOGGER.error(msg)
            raise SnapshotMigrationRequired(
                "Look into 1.5 dbt-athena docs for the complete migration procedure"
            )

    def _generate_snapshot_migration_sql(
        self, relation: AthenaRelation, table_columns: List[str]
    ) -> str:
        """Generate a sequence of queries that can be used to migrate the existing table to the new format.

        The queries perform the following steps:
        - Backup the existing table
        - Make the necessary modifications and store the results in a staging table
        - Delete the target table (users might have to delete the S3 files manually)
        - Copy the content of the staging table to the final table
        - Delete the staging table
        """
        col_csv = f", \n{' ' * 16}".join(table_columns)
        staging_relation = relation.incorporate(
            path={"identifier": relation.identifier + "__dbt_tmp_migration_staging"}  # type:ignore
        )
        ctas = dedent(
            f"""\
            select
                {col_csv} ,
                dbt_snapshot_at as dbt_updated_at,
                dbt_valid_from,
                if(dbt_valid_to > cast('9000-01-01' as timestamp), null, dbt_valid_to) as dbt_valid_to,
                dbt_scd_id
            from {relation}
            where dbt_change_type != 'delete'
            ;"""
        )
        staging_sql = self.execute_macro(
            "create_table_as",
            kwargs=dict(temporary=True, relation=staging_relation, compiled_code=ctas),
        )

        backup_relation = relation.incorporate(
            path={"identifier": relation.identifier + "__dbt_tmp_migration_backup"}  # type:ignore
        )
        backup_sql = self.execute_macro(
            "create_table_as",
            kwargs=dict(
                temporary=True,
                relation=backup_relation,
                compiled_code=f"select * from {relation};",
            ),
        )

        drop_target_sql = f"drop table {relation.render_hive()};"

        copy_to_target_sql = self.execute_macro(
            "create_table_as",
            kwargs=dict(relation=relation, compiled_code=f"select * from {staging_relation};"),
        )

        drop_staging_sql = f"drop table {staging_relation.render_hive()};"

        return "\n".join(
            [
                "-- Backup original table",
                backup_sql.strip(),
                "\n\n-- Store new results in staging table",
                staging_sql.strip(),
                "\n\n-- Drop target table\n"
                "-- Note: you will need to manually remove the S3 files if you have a static table location\n",
                drop_target_sql.strip(),
                "\n\n-- Copy staging to target",
                copy_to_target_sql.strip(),
                "\n\n-- Drop staging table",
                drop_staging_sql.strip(),
            ]
        )

    @available
    def is_list(self, value: Any) -> bool:
        """
        This function is intended to test whether a Jinja object is
        a list since this is complicated with purely Jinja syntax.
        """
        return isinstance(value, list)

    @staticmethod
    def _get_table_input(table: TableTypeDef) -> TableInputTypeDef:
        """
        Prepare Glue Table dictionary to be a table_input argument of update_table() method.

        This is needed because update_table() does not accept some read-only fields of table dictionary
        returned by get_table() method.
        """
        return {k: v for k, v in table.items() if k in TableInputTypeDef.__annotations__}

    @available
    def run_query_with_partitions_limit_catching(self, sql: str) -> str:
        try:
            cursor = self._run_query(sql)
        except AthenaError as e:
            if "TOO_MANY_OPEN_PARTITIONS" in str(e):
                return "TOO_MANY_OPEN_PARTITIONS"
            raise e
        return f'{{"rowcount":{cursor.rowcount},"data_scanned_in_bytes":{cursor.data_scanned_in_bytes}}}'

    @available
    def format_partition_keys(self, partition_keys: List[str]) -> str:
        return ", ".join([self.format_one_partition_key(k) for k in partition_keys])

    @available
    def format_one_partition_key(self, partition_key: str) -> str:
        """Check if partition key uses Iceberg hidden partitioning or bucket partitioning"""
        hidden = re.search(r"^(hour|day|month|year)\((.+)\)", partition_key.lower())
        bucket = re.search(r"bucket\((.+),", partition_key.lower())
        if hidden:
            return f"date_trunc('{hidden.group(1)}', {hidden.group(2)})"
        elif bucket:
            return bucket.group(1)
        else:
            return partition_key.lower()

    @available
    def murmur3_hash(self, value: Any, num_buckets: int) -> int:
        """
        Computes a hash for the given value using the MurmurHash3 algorithm and returns a bucket number.

        This method was adopted from https://github.com/apache/iceberg-python/blob/main/pyiceberg/transforms.py#L240
        """
        if isinstance(value, int):  # int, long
            hash_value = mmh3.hash(struct.pack("<q", value))
        elif isinstance(value, (datetime, date)):  # date, time, timestamp, timestampz
            timestamp = (
                int(value.timestamp())
                if isinstance(value, datetime)
                else int(value.strftime("%s"))
            )
            hash_value = mmh3.hash(struct.pack("<q", timestamp))
        elif isinstance(value, (str, bytes)):  # string
            hash_value = mmh3.hash(value)
        else:
            raise TypeError(f"Need to add support data type for hashing: {type(value)}")

        return int((hash_value & self.INTEGER_MAX_VALUE_32_BIT_SIGNED) % num_buckets)

    @available
    def format_value_for_partition(self, value: Any, column_type: str) -> Tuple[str, str]:
        """Formats a value based on its column type for inclusion in a SQL query."""
        comp_func = "="  # Default comparison function
        if value is None:
            return "null", " is "
        elif column_type == "integer":
            return str(value), comp_func
        elif column_type == "string":
            # Properly escape single quotes in the string value
            escaped_value = str(value).replace("'", "''")
            return f"'{escaped_value}'", comp_func
        elif column_type == "date":
            return f"DATE'{value}'", comp_func
        elif column_type == "timestamp":
            return f"TIMESTAMP'{value}'", comp_func
        else:
            # Raise an error for unsupported column types
            raise ValueError(f"Unsupported column type: {column_type}")

    @available
    def run_operation_with_potential_multiple_runs(self, query: str, op: str) -> None:
        while True:
            try:
                self._run_query(query)
                break
            except AthenaError as e:
                if f"ICEBERG_{op.upper()}_MORE_RUNS_NEEDED" not in str(e):
                    raise e

    def _run_query(self, sql: str) -> AthenaCursor:
        query = self.connections._add_query_comment(sql)
        conn = self.connections.get_thread_connection()
        cursor: AthenaCursor = conn.handle.cursor()
        LOGGER.debug(f"Running Athena query:\n{query}")
        try:
            cursor.execute(query)
        except AthenaError as e:
            LOGGER.debug(f"CAUGHT EXCEPTION: {e}")
            raise e
        return cursor

    @classmethod
    def _get_adapter_specific_run_info(cls, config: RelationConfig) -> Dict[str, Any]:
        try:
            table_format = config._extra.get("table_type")  # type:ignore
        except AttributeError:
            table_format = None
        return {
            "adapter_type": "athena",
            "table_format": table_format,
        }
