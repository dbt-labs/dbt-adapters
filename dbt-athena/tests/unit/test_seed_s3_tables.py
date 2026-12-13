"""Unit tests for dbt-athena seed macros on S3 Tables catalogs."""

import os
import re
from types import SimpleNamespace
from unittest import mock

import agate
import jinja2

from dbt.adapters.athena import constants
from dbt.adapters.athena.catalogs import S3TablesCatalogIntegration
from dbt.adapters.athena.impl import AthenaAdapter
from dbt.adapters.athena.relation import AthenaRelation

_MACROS_DIR = os.path.normpath(
    os.path.join(
        os.path.dirname(__file__),
        os.pardir,
        os.pardir,
        "src",
        "dbt",
        "include",
        "athena",
        "macros",
    )
)


class _ModelConfig(dict):
    """Dict-like model stub supporting both attribute and key access."""

    def __init__(self, alias, schema, database, config=None):
        super().__init__(alias=alias, schema=schema, database=database, config=config or {})
        self.alias = alias
        self.schema = schema
        self.database = database
        self.config = config or {}


class _MacroReturn(Exception):
    """Mirrors dbt's MacroReturn so {{ return(val) }} returns val to callers."""

    def __init__(self, value):
        self.value = value


def _wrap_macro(fn):
    def _wrapped(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except _MacroReturn as ret:
            return ret.value

    return _wrapped


def _build_seed_env(
    model,
    config_values=None,
    s3_tables_catalog=False,
    use_real_create_table_as=False,
):
    """Build a Jinja2 environment loaded with dbt-athena seed (and optionally CTAS) macros."""
    config_values = config_values or {}
    executed_statements = []
    create_table_as_calls = []
    load_csv_calls = []
    logs = []
    return_holder = {}

    adapter = mock.MagicMock()
    adapter.is_s3_tables_database.side_effect = lambda db: bool(
        db and db.lower().startswith(f"{constants.S3_TABLES_GLUE_CATALOG_PREFIX.lower()}/")
    )
    adapter.convert_type.side_effect = AthenaAdapter.convert_type
    adapter.quote_seed_column.side_effect = (
        lambda col, quote_cfg, quote_char=None: f"{quote_char or '\"'}{col}{quote_char or '\"'}"
        if quote_cfg
        else col
    )
    adapter.generate_s3_location.return_value = "s3://test-bucket/seeds/my_seed"
    adapter.upload_seed_to_s3.return_value = "s3://test-bucket/seeds/my_seed__dbt_tmp"

    if s3_tables_catalog:
        integration = S3TablesCatalogIntegration(
            SimpleNamespace(
                name="my_s3_tables",
                catalog_name="my_s3_tables",
                catalog_type=constants.S3_TABLES_CATALOG_TYPE,
                table_format=constants.ICEBERG_TABLE_FORMAT,
                external_volume=None,
                file_format=constants.PARQUET_FILE_FORMAT,
                catalog_database=model.database,
                adapter_properties={},
            )
        )
        adapter.build_catalog_relation.return_value = integration.build_relation(model)
    else:
        adapter.build_catalog_relation.return_value = None

    config = mock.MagicMock()
    config.model = model

    def _config_get(key, *args, **kwargs):
        if key == "contract":
            return SimpleNamespace(enforced=False)
        if key in config_values:
            return config_values[key]
        if args:
            return args[0]
        return kwargs.get("default")

    config.get.side_effect = _config_get

    target = SimpleNamespace(
        s3_data_dir="s3://test-bucket/tables",
        s3_data_naming="schema_table",
        s3_tmp_table_dir="s3://test-bucket/tmp",
        seed_s3_upload_args=None,
    )

    def _statement(name="_", caller=None, **kwargs):
        sql = caller() if caller else ""
        executed_statements.append((name, sql))
        return ""

    def _return(value):
        return_holder["value"] = value
        raise _MacroReturn(value)

    def _stub_create_table_as(temporary, relation, sql, language="sql", skip_partitioning=False):
        create_table_as_calls.append(
            {
                "temporary": temporary,
                "relation": relation,
                "sql": sql,
                "language": language,
            }
        )
        return f"create table {relation.render()} with (table_type='iceberg', is_external=false, format='parquet') as {sql}"

    def _stub_default_load_csv_rows(m, tbl):
        load_csv_calls.append((m, tbl))
        return f"insert into {m['schema']}.{m['alias']} values (...)"

    context = {
        "adapter": adapter,
        "api": SimpleNamespace(Relation=AthenaRelation),
        "config": config,
        "target": target,
        "modules": SimpleNamespace(re=re),
        "statement": _statement,
        "log": lambda msg, *args, **kwargs: logs.append(msg) or "",
        "return": _return,
        "drop_relation": mock.MagicMock(return_value=""),
        "default__load_csv_rows": _stub_default_load_csv_rows,
        "exceptions": SimpleNamespace(
            raise_compiler_error=lambda msg: (_ for _ in ()).throw(RuntimeError(msg))
        ),
    }

    env = jinja2.Environment(
        loader=jinja2.FileSystemLoader(_MACROS_DIR),
        extensions=["jinja2.ext.do"],
    )
    env.filters["as_bool"] = bool

    ddl_tpl = env.get_template("utils/ddl_dml_data_type.sql", globals=context)
    context["ddl_data_type"] = _wrap_macro(ddl_tpl.module.ddl_data_type)

    if use_real_create_table_as:
        resolve_tpl = env.get_template(
            "materializations/models/helpers/resolve_table_type.sql",
            globals=context,
        )
        context["resolve_table_type"] = _wrap_macro(resolve_tpl.module.resolve_table_type)

        ctas_tpl = env.get_template(
            "materializations/models/table/create_table_as.sql",
            globals=context,
        )
        context["create_table_as"] = _wrap_macro(ctas_tpl.module.create_table_as)
        adapter.dispatch.side_effect = (
            lambda name, pkg=None: _wrap_macro(ctas_tpl.module.athena__create_table_as)
            if name == "create_table_as"
            else mock.MagicMock()
        )
    else:
        context["create_table_as"] = _stub_create_table_as

    helpers_tpl = env.get_template("materializations/seeds/helpers.sql", globals=context)
    wrapped_helpers = SimpleNamespace(
        create_csv_table_s3_tables=_wrap_macro(helpers_tpl.module.create_csv_table_s3_tables),
        create_csv_table_insert=_wrap_macro(helpers_tpl.module.create_csv_table_insert),
        create_csv_table_upload=_wrap_macro(helpers_tpl.module.create_csv_table_upload),
        athena__create_csv_table=_wrap_macro(helpers_tpl.module.athena__create_csv_table),
        athena__load_csv_rows=_wrap_macro(helpers_tpl.module.athena__load_csv_rows),
    )
    helpers_tpl.globals["create_csv_table_s3_tables"] = wrapped_helpers.create_csv_table_s3_tables
    helpers_tpl.globals["create_csv_table_insert"] = wrapped_helpers.create_csv_table_insert
    helpers_tpl.globals["create_csv_table_upload"] = wrapped_helpers.create_csv_table_upload
    return SimpleNamespace(
        helpers=wrapped_helpers,
        adapter=adapter,
        executed_statements=executed_statements,
        create_table_as_calls=create_table_as_calls,
        load_csv_calls=load_csv_calls,
        logs=logs,
        return_holder=return_holder,
    )


class TestSeedS3Tables:
    def test_athena_create_csv_table_routes_s3_tables_regardless_of_seed_by_insert(self):
        agate_table = agate.Table.from_object([{"id": 1, "name": "alice"}])
        model = _ModelConfig("my_seed", "my_schema", "s3tablescatalog/my-bucket")

        for seed_by_insert in (False, True):
            ctx = _build_seed_env(model, config_values={"seed_by_insert": seed_by_insert})
            ctx.helpers.athena__create_csv_table(model, agate_table)

            sql = ctx.return_holder["value"]
            assert "create external table" not in sql.lower()
            assert "where 1 = 0" in sql
            assert len(ctx.create_table_as_calls) == 1
            assert ctx.create_table_as_calls[0]["temporary"] is False
            ctx.adapter.upload_seed_to_s3.assert_not_called()
            ctx.adapter.generate_s3_location.assert_not_called()

    def test_athena_create_csv_table_preserves_standard_catalog_paths(self):
        agate_table = agate.Table.from_object([{"id": 1, "name": "alice"}])
        model = _ModelConfig("my_seed", "my_schema", "awsdatacatalog")

        # Default upload flow
        ctx_upload = _build_seed_env(model, config_values={"seed_by_insert": False})
        ctx_upload.helpers.athena__create_csv_table(model, agate_table)
        ctx_upload.adapter.upload_seed_to_s3.assert_called_once()
        assert any("create external table" in stmt.lower() for _, stmt in ctx_upload.executed_statements)

        # Explicit seed_by_insert flow
        ctx_insert = _build_seed_env(model, config_values={"seed_by_insert": True})
        ctx_insert.helpers.athena__create_csv_table(model, agate_table)
        ctx_insert.adapter.generate_s3_location.assert_called_once()
        assert any("create external table" in stmt.lower() for _, stmt in ctx_insert.executed_statements)
        assert ctx_insert.create_table_as_calls == []

    def test_create_csv_table_s3_tables_column_types_quoting_and_lakeformation(self):
        agate_table = agate.Table.from_object([{"id": 1, "label": "hello", "amount": 2.5}])
        model = _ModelConfig("my_seed", "my_schema", "s3tablescatalog/my-bucket")
        lf_tags = {"tag_key": "tag_val"}
        lf_grants = {"data_location": ["SELECT"]}

        ctx = _build_seed_env(
            model,
            config_values={
                "column_types": {"id": "bigint", "label": "string"},
                "quote_columns": True,
                "lf_tags_config": lf_tags,
                "lf_grants": lf_grants,
            },
        )
        ctx.helpers.create_csv_table_s3_tables(model, agate_table)

        select_sql = ctx.create_table_as_calls[0]["sql"]
        assert 'cast(null as bigint) as "id"' in select_sql
        assert 'cast(null as varchar) as "label"' in select_sql
        assert '"amount"' in select_sql
        assert "where 1 = 0" in select_sql
        assert len(ctx.executed_statements) == 1
        ctx.adapter.add_lf_tags.assert_called_once()
        ctx.adapter.apply_lf_grants.assert_called_once()

    def test_create_csv_table_s3_tables_end_to_end_ctas_no_location(self):
        agate_table = agate.Table.from_object([{"id": 1, "name": "alice"}])
        model = _ModelConfig(
            "my_seed",
            "my_schema",
            "s3tablescatalog/my-bucket",
            config={"catalog_name": "my_s3_tables"},
        )
        ctx = _build_seed_env(
            model,
            config_values={"seed_by_insert": False},
            s3_tables_catalog=True,
            use_real_create_table_as=True,
        )
        ctx.helpers.athena__create_csv_table(model, agate_table)

        rendered_sql = ctx.return_holder["value"]
        assert 'create table "s3tablescatalog/my-bucket"."my_schema"."my_seed"' in rendered_sql
        assert "table_type='iceberg'" in rendered_sql
        assert "is_external=false" in rendered_sql
        assert "format='parquet'" in rendered_sql
        assert "where 1 = 0" in rendered_sql
        assert "location" not in rendered_sql.lower()
        assert "external_location" not in rendered_sql.lower()
        ctx.adapter.delete_from_s3.assert_not_called()
        ctx.adapter.generate_s3_location.assert_not_called()

    def test_athena_load_csv_rows_uses_insert_for_s3_tables(self):
        agate_table = agate.Table.from_object([{"id": 1}])

        s3_model = _ModelConfig("my_seed", "my_schema", "s3tablescatalog/my-bucket")
        ctx_s3 = _build_seed_env(s3_model, config_values={"seed_by_insert": False})
        result_s3 = ctx_s3.helpers.athena__load_csv_rows(s3_model, agate_table).strip()
        assert len(ctx_s3.load_csv_calls) == 1
        assert result_s3.startswith("insert into")

        glue_model = _ModelConfig("my_seed", "my_schema", "awsdatacatalog")
        ctx_glue_upload = _build_seed_env(glue_model, config_values={"seed_by_insert": False})
        result_glue_upload = ctx_glue_upload.helpers.athena__load_csv_rows(
            glue_model, agate_table
        ).strip()
        assert ctx_glue_upload.load_csv_calls == []
        assert result_glue_upload == "select 1"

        ctx_glue_insert = _build_seed_env(glue_model, config_values={"seed_by_insert": True})
        result_glue_insert = ctx_glue_insert.helpers.athena__load_csv_rows(
            glue_model, agate_table
        ).strip()
        assert len(ctx_glue_insert.load_csv_calls) == 1
        assert result_glue_insert.startswith("insert into")
