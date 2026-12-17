"""
Functional tests for custom incremental dynamic tables (CI DT): a `dynamic_table` model with
`refresh_mode='CUSTOM_INCREMENTAL'` and a `snowflake.refresh_using` block with `strategy='merge'`
deploys as `create dynamic table X (<columns>) ... refresh using (merge into SELF ...)`, reading
its change source with `{{ changes(...) }}`. These require a live Snowflake connection.

Test flow:
  1. ARRANGE -- the `setup` fixture creates the change source `orders` with change tracking on
     and builds the models (`dbt run`).
  2. ACT -- DML against `orders`, then `alter dynamic table ... refresh`; or edit a model and run.
  3. ASSERT -- read the CI DT's rows back, and its definition with `describe_dynamic_table`.
  4. TEARDOWN -- the `setup` fixture drops the schema so each test starts clean.
"""

import os

import pytest

from dbt.tests.util import run_dbt, run_dbt_and_capture

from tests.functional.utils import describe_dynamic_table, update_model

WAREHOUSE = os.getenv("SNOWFLAKE_TEST_WAREHOUSE")

SOURCES = """
version: 2
sources:
  - name: raw
    schema: "{{ target.schema }}"
    tables:
      - name: orders
      - name: events
      - name: untracked
"""


IS_DELETED = "o.METADATA$ACTION = 'DELETE' and not o.METADATA$ISUPDATE as is_deleted"
COLUMNS = ["o.order_id", "o.amount", IS_DELETED]


def _update_filter(alias):
    """An UPDATE is a DELETE + INSERT pair in CHANGES; keep one row per key."""
    return f"not ({alias}METADATA$ACTION = 'DELETE' and {alias}METADATA$ISUPDATE)"


def _ci_select(*, columns=COLUMNS, source="orders", mode="default"):
    select_list = ",\n    ".join(columns)
    return f"""select
    {select_list}
from {{{{ changes(source('raw', '{source}'), '{mode}') }}}} as o
where {_update_filter("o.")}
"""


MERGE_ON_ORDER_ID = {
    "strategy": "merge",
    "unique_key": "order_id",
    "delete_condition": "DBT_INTERNAL_SOURCE.is_deleted",
}


def _ci_model(
    *,
    refresh_using=MERGE_ON_ORDER_ID,
    scheduler="disable",
    config=(),
    body=None,
    **select,
):
    """A CI DT model. `refresh_using` is the `snowflake.refresh_using` block; `config` adds
    `key=value` entries to config(); `body` replaces the default select (`_ci_select(**select)`).
    """
    entries = [
        "materialized='dynamic_table'",
        f"snowflake_warehouse='{WAREHOUSE}'",
        "refresh_mode='CUSTOM_INCREMENTAL'",
        f"snowflake={{'refresh_using': {refresh_using!r}}}",
    ]
    if scheduler:
        entries.append(f"scheduler='{scheduler}'")
    entries.extend(config)
    config_block = "{{ config(\n    " + ",\n    ".join(entries) + ",\n) }}"
    return config_block + "\n" + (body if body is not None else _ci_select(**select))


CI_MODEL = _ci_model()

REGULAR_MODEL = f"""
{{{{ config(
    materialized='dynamic_table',
    snowflake_warehouse='{WAREHOUSE}',
    scheduler='disable',
) }}}}
select order_id, amount, false as is_deleted from {{{{ source('raw', 'orders') }}}}
"""


def _rows(project, name):
    rows = project.run_sql(
        f"select order_id, amount, is_deleted from {project.database}.{project.test_schema}.{name}"
        " order by order_id, amount",
        fetch="all",
    )
    return [(int(order_id), float(amount), is_deleted) for order_id, amount, is_deleted in rows]


def _created_on(project, name):
    rows = project.run_sql(
        f"show dynamic tables like '{name.upper()}' in schema"
        f" {project.database}.{project.test_schema}",
        fetch="all",
    )
    return next(row[0] for row in rows if str(row[1]).upper() == name.upper())


def _column_types(project, name):
    rows = project.run_sql(
        f"describe table {project.database}.{project.test_schema}.{name}", fetch="all"
    )
    return {row[0]: row[1] for row in rows}


def _orders(project):
    return f"{project.database}.{project.test_schema}.orders"


def refresh_dynamic_table(project, name):
    project.run_sql(f"alter dynamic table {project.database}.{project.test_schema}.{name} refresh")


def _create_orders(project):
    project.run_sql(f"create schema if not exists {project.database}.{project.test_schema}")
    project.run_sql(
        f"create or replace table {_orders(project)} (order_id number, amount number(10,2))"
        " change_tracking = true"
    )


class _CustomIncrementalBase:
    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield {"sources.yml": SOURCES, "orders_ci.sql": CI_MODEL}

    @pytest.fixture(scope="function", autouse=True)
    def setup(self, project):
        _create_orders(project)
        run_dbt(["run"])
        yield
        project.run_sql(f"drop schema if exists {project.test_schema} cascade")


class TestCustomIncrementalMerge(_CustomIncrementalBase):
    def test_creates_a_refresh_using_merge_definition(self, project):
        dynamic_table = describe_dynamic_table(project, "orders_ci")
        assert dynamic_table.refresh_mode == "CUSTOM_INCREMENTAL"
        query = dynamic_table.query.lower()
        assert "refresh using (" in query
        assert "merge into self as dbt_internal_dest" in query
        assert "changes(information => default)" in query
        assert "at(offset => 0)" not in query

    def test_merge_applies_inserts_updates_and_deletes(self, project):
        project.run_sql(f"insert into {_orders(project)} values (1, 10), (2, 20), (3, 30)")
        refresh_dynamic_table(project, "orders_ci")
        assert _rows(project, "orders_ci") == [
            (1, 10.0, False),
            (2, 20.0, False),
            (3, 30.0, False),
        ]

        project.run_sql(f"update {_orders(project)} set amount = 21 where order_id = 2")
        project.run_sql(f"delete from {_orders(project)} where order_id = 3")
        project.run_sql(f"insert into {_orders(project)} values (4, 40)")
        refresh_dynamic_table(project, "orders_ci")
        assert _rows(project, "orders_ci") == [
            (1, 10.0, False),
            (2, 21.0, False),
            (4, 40.0, False),
        ]

        # a deleted key can come back
        project.run_sql(f"insert into {_orders(project)} values (3, 33)")
        refresh_dynamic_table(project, "orders_ci")
        assert _rows(project, "orders_ci") == [
            (1, 10.0, False),
            (2, 21.0, False),
            (3, 33.0, False),
            (4, 40.0, False),
        ]

    def test_unchanged_model_is_a_no_op(self, project):
        created_on = _created_on(project, "orders_ci")
        _, logs = run_dbt_and_capture(["run"])
        assert "No configuration changes were identified" in logs
        assert _created_on(project, "orders_ci") == created_on

    def test_body_edit_without_the_flag_is_a_no_op(self, project):
        created_on = _created_on(project, "orders_ci")
        update_model(
            project,
            "orders_ci",
            _ci_model(columns=[*COLUMNS, "o.amount * 2 as doubled"]),
        )
        _, logs = run_dbt_and_capture(["run"])
        assert "No configuration changes were identified" in logs
        assert _created_on(project, "orders_ci") == created_on
        assert "doubled" not in describe_dynamic_table(project, "orders_ci").query.lower()

    def test_refresh_using_edit_without_the_flag_is_a_no_op(self, project):
        created_on = _created_on(project, "orders_ci")
        update_model(
            project,
            "orders_ci",
            _ci_model(
                refresh_using={
                    **MERGE_ON_ORDER_ID,
                    "unique_key": ["order_id", "amount"],
                }
            ),
        )
        _, logs = run_dbt_and_capture(["run"])
        assert "No configuration changes were identified" in logs
        assert _created_on(project, "orders_ci") == created_on
        assert (
            "dbt_internal_dest.amount"
            not in describe_dynamic_table(project, "orders_ci").query.lower()
        )

    def test_full_refresh_rebuilds(self, project):
        project.run_sql(f"insert into {_orders(project)} values (1, 10)")
        created_on = _created_on(project, "orders_ci")
        run_dbt(["run", "--full-refresh"])
        assert _created_on(project, "orders_ci") != created_on
        assert describe_dynamic_table(project, "orders_ci").refresh_mode == "CUSTOM_INCREMENTAL"


class TestCustomIncrementalAlter(_CustomIncrementalBase):
    """With the flag off, a config change an ALTER can apply is altered, as on a regular DT."""

    def test_target_lag_change_is_altered_in_place(self, project):
        project.run_sql(f"insert into {_orders(project)} values (1, 10)")
        refresh_dynamic_table(project, "orders_ci")
        created_on = _created_on(project, "orders_ci")

        update_model(
            project,
            "orders_ci",
            _ci_model(scheduler=None, config=["target_lag='2 minutes'"]),
        )
        run_dbt(["run"])
        dynamic_table = describe_dynamic_table(project, "orders_ci")
        assert dynamic_table.target_lag == "2 minutes"
        assert dynamic_table.refresh_mode == "CUSTOM_INCREMENTAL"
        assert _created_on(project, "orders_ci") == created_on
        assert _rows(project, "orders_ci") == [(1, 10.0, False)]


class TestCustomIncrementalCompositeKeyAppendOnly(_CustomIncrementalBase):
    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield {
            "sources.yml": SOURCES,
            "orders_ci.sql": _ci_model(
                refresh_using={
                    "strategy": "merge",
                    "unique_key": ["order_id", "amount"],
                },
                mode="append_only",
                config=["transient=true"],
            ),
        }

    def test_append_only_ignores_deletes(self, project):
        assert "changes(information => append_only)" in (
            describe_dynamic_table(project, "orders_ci").query.lower()
        )
        project.run_sql(f"insert into {_orders(project)} values (1, 10), (2, 20)")
        refresh_dynamic_table(project, "orders_ci")
        project.run_sql(f"delete from {_orders(project)} where order_id = 1")
        project.run_sql(f"insert into {_orders(project)} values (1, 11)")
        refresh_dynamic_table(project, "orders_ci")
        assert _rows(project, "orders_ci") == [
            (1, 10.0, False),
            (1, 11.0, False),
            (2, 20.0, False),
        ]


class TestCustomIncrementalEphemeralUpstream(_CustomIncrementalBase):
    """Discovery runs the compiled SQL, so an ephemeral model's injected CTE comes along."""

    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield {
            "sources.yml": SOURCES,
            "multiplier.sql": "{{ config(materialized='ephemeral') }} select 2 as factor",
            "orders_ci.sql": _ci_model(
                columns=[
                    *COLUMNS,
                    "o.amount * (select factor from {{ ref('multiplier') }}) as doubled",
                ]
            ),
        }

    def test_ephemeral_upstream_builds_and_refreshes(self, project):
        project.run_sql(f"insert into {_orders(project)} values (1, 10)")
        refresh_dynamic_table(project, "orders_ci")
        doubled = project.run_sql(
            f"select doubled from {project.database}.{project.test_schema}.orders_ci",
            fetch="one",
        )[0]
        assert float(doubled) == 20.0


class TestCustomIncrementalEmpty(_CustomIncrementalBase):
    def test_empty_run_stays_empty_until_full_refresh(self, project):
        run_dbt(["run", "--empty", "--full-refresh"])
        assert "limit 0" in describe_dynamic_table(project, "orders_ci").query.lower()
        project.run_sql(f"insert into {_orders(project)} values (1, 10)")
        refresh_dynamic_table(project, "orders_ci")
        assert _rows(project, "orders_ci") == []

        run_dbt(["run", "--full-refresh"])
        project.run_sql(f"insert into {_orders(project)} values (2, 20)")
        refresh_dynamic_table(project, "orders_ci")
        assert (2, 20.0, False) in _rows(project, "orders_ci")


class TestCustomIncrementalSwitch(_CustomIncrementalBase):
    """CREATE OR ALTER can't convert between a regular and a CI DT, so a switch replaces."""

    def test_switch_to_regular_and_back(self, project):
        project.run_sql(f"insert into {_orders(project)} values (1, 10)")

        update_model(project, "orders_ci", REGULAR_MODEL)
        run_dbt(["run"])
        assert describe_dynamic_table(project, "orders_ci").refresh_mode != "CUSTOM_INCREMENTAL"
        assert _rows(project, "orders_ci") == [(1, 10.0, False)]

        update_model(project, "orders_ci", CI_MODEL)
        run_dbt(["run"])
        assert describe_dynamic_table(project, "orders_ci").refresh_mode == "CUSTOM_INCREMENTAL"


class TestCustomIncrementalSwitchContinue(_CustomIncrementalBase):
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"models": {"on_configuration_change": "continue"}}

    def test_continue_skips_the_switch(self, project):
        update_model(project, "orders_ci", REGULAR_MODEL)
        _, logs = run_dbt_and_capture(["run"])
        assert "`on_configuration_change` was set to `continue`" in logs
        assert describe_dynamic_table(project, "orders_ci").refresh_mode == "CUSTOM_INCREMENTAL"


class TestCustomIncrementalSwitchFail(_CustomIncrementalBase):
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"models": {"on_configuration_change": "fail"}}

    def test_fail_raises_on_the_switch(self, project):
        update_model(project, "orders_ci", REGULAR_MODEL)
        run_dbt(["run"], expect_pass=False)
        assert describe_dynamic_table(project, "orders_ci").refresh_mode == "CUSTOM_INCREMENTAL"


class TestCustomIncrementalCreateOrAlter(_CustomIncrementalBase):
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"snowflake_dynamic_table_create_or_alter": True}}

    def test_body_edit_applies_in_place_to_later_changes(self, project):
        project.run_sql(f"insert into {_orders(project)} values (1, 10)")
        refresh_dynamic_table(project, "orders_ci")
        created_on = _created_on(project, "orders_ci")

        update_model(
            project,
            "orders_ci",
            _ci_model(columns=[*COLUMNS, "o.amount * 2 as doubled"]),
        )
        run_dbt(["run"])
        assert _created_on(project, "orders_ci") == created_on
        assert "doubled" in describe_dynamic_table(project, "orders_ci").query.lower()

        project.run_sql(f"insert into {_orders(project)} values (2, 20)")
        refresh_dynamic_table(project, "orders_ci")
        rows = project.run_sql(
            f"select order_id, doubled from {project.database}.{project.test_schema}.orders_ci"
            " order by order_id",
            fetch="all",
        )
        # only rows changed after the edit get the new column
        assert [(int(order_id), doubled) for order_id, doubled in rows] == [
            (1, None),
            (2, 40),
        ]

    def test_refresh_using_edit_applies_in_place(self, project):
        created_on = _created_on(project, "orders_ci")
        update_model(
            project,
            "orders_ci",
            _ci_model(
                refresh_using={
                    **MERGE_ON_ORDER_ID,
                    "unique_key": ["order_id", "amount"],
                }
            ),
        )
        run_dbt(["run"])
        assert _created_on(project, "orders_ci") == created_on
        assert (
            "dbt_internal_dest.amount"
            in describe_dynamic_table(project, "orders_ci").query.lower()
        )

    def test_switch_to_regular_replaces(self, project):
        created_on = _created_on(project, "orders_ci")
        update_model(project, "orders_ci", REGULAR_MODEL)
        run_dbt(["run"])
        assert _created_on(project, "orders_ci") != created_on
        assert describe_dynamic_table(project, "orders_ci").refresh_mode != "CUSTOM_INCREMENTAL"


ATTRIBUTES_SCHEMA = """
version: 2
models:
  - name: orders_ci
    description: Orders, merged by key
    columns:
      - name: order_id
        description: The order key
"""


def _attributes_model(cluster_by="order_id"):
    return _ci_model(
        config=[
            f"cluster_by=['{cluster_by}']",
            "copy_grants=true",
            "persist_docs={'relation': true, 'columns': true}",
        ]
    )


class TestCustomIncrementalAttributes(_CustomIncrementalBase):
    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield {
            "sources.yml": SOURCES,
            "schema.yml": ATTRIBUTES_SCHEMA,
            "orders_ci.sql": _attributes_model(),
        }

    def test_persist_docs(self, project):
        table_comment = project.run_sql(
            f"select comment from {project.database}.information_schema.tables"
            f" where table_schema = '{project.test_schema.upper()}' and table_name = 'ORDERS_CI'",
            fetch="one",
        )[0]
        assert table_comment == "Orders, merged by key"
        comment = project.run_sql(
            f"select comment from {project.database}.information_schema.columns"
            f" where table_schema = '{project.test_schema.upper()}'"
            " and table_name = 'ORDERS_CI' and column_name = 'ORDER_ID'",
            fetch="one",
        )[0]
        assert comment == "The order key"

    def test_cluster_by_change_is_altered_in_place(self, project):
        created_on = _created_on(project, "orders_ci")
        update_model(project, "orders_ci", _attributes_model(cluster_by="amount"))
        run_dbt(["run"])
        assert _created_on(project, "orders_ci") == created_on
        assert "AMOUNT" in describe_dynamic_table(project, "orders_ci").cluster_by.upper()

    def test_copy_grants_keep_a_grant_across_full_refresh(self, project):
        relation = f"{project.database}.{project.test_schema}.orders_ci"
        project.run_sql(f"grant select on dynamic table {relation} to role public")
        created_on = _created_on(project, "orders_ci")
        run_dbt(["run", "--full-refresh"])
        assert _created_on(project, "orders_ci") != created_on
        grants = project.run_sql(f"show grants on dynamic table {relation}", fetch="all")
        assert any(row[1] == "SELECT" and row[5] == "PUBLIC" for row in grants)


EVENTS_MODEL = f"""
{{{{ config(
    materialized='dynamic_table',
    snowflake_warehouse='{WAREHOUSE}',
    refresh_mode='CUSTOM_INCREMENTAL',
    snowflake={{'refresh_using': {{'strategy': 'merge', 'unique_key': 'id'}}}},
    scheduler='disable',
) }}}}
select id, name, ts_ntz, ts_ltz, ts_tz, payload, d, f, b
from {{{{ changes(source('raw', 'events'), 'append_only') }}}}
"""


class TestCustomIncrementalColumnTypes(_CustomIncrementalBase):
    """Discovered types are declared in the DDL (`SnowflakeColumn.data_type`)."""

    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield {"sources.yml": SOURCES, "events_ci.sql": EVENTS_MODEL}

    @pytest.fixture(scope="function", autouse=True)
    def setup(self, project):
        project.run_sql(f"create schema if not exists {project.database}.{project.test_schema}")
        project.run_sql(
            f"create or replace table {project.database}.{project.test_schema}.events ("
            "id number, name varchar(20), ts_ntz timestamp_ntz(3), ts_ltz timestamp_ltz,"
            " ts_tz timestamp_tz, payload variant, d date, f float, b boolean"
            ") change_tracking = true"
        )
        run_dbt(["run"])
        yield
        project.run_sql(f"drop schema if exists {project.test_schema} cascade")

    def test_types_are_declared_and_values_round_trip(self, project):
        types = _column_types(project, "events_ci")
        assert types["ID"] == "NUMBER(38,0)"
        assert types["NAME"] == "VARCHAR(20)"
        # precision is dropped, so the declared type is the widest
        assert types["TS_NTZ"] == "TIMESTAMP_NTZ(9)"
        assert types["TS_LTZ"] == "TIMESTAMP_LTZ(9)"
        assert types["TS_TZ"] == "TIMESTAMP_TZ(9)"
        assert types["PAYLOAD"] == "VARIANT"
        assert types["D"] == "DATE"
        assert types["F"] == "FLOAT"
        assert types["B"] == "BOOLEAN"

        events = f"{project.database}.{project.test_schema}.events"
        project.run_sql(
            f"insert into {events} select 1, 'alice', '2026-01-02 03:04:05.678',"
            " '2026-01-02 03:04:05 +01:00', '2026-01-02 03:04:05 +01:00',"
            " object_construct('k', array_construct(1, 2)), '2026-01-02', 1.5, true"
        )
        refresh_dynamic_table(project, "events_ci")
        source_row = project.run_sql(
            f"select id, name, ts_ntz, ts_ltz, ts_tz, payload, d, f, b from {events}",
            fetch="one",
        )
        dt_row = project.run_sql(
            "select id, name, ts_ntz, ts_ltz, ts_tz, payload, d, f, b from"
            f" {project.database}.{project.test_schema}.events_ci",
            fetch="one",
        )
        assert dt_row == source_row


CTE_BODY = f"""with src as (
    select * from {{{{ changes(source('raw', 'orders'), 'default') }}}}
    where {_update_filter("")}
)
select o.order_id, o.amount, {IS_DELETED}
from src as o
"""


class TestCustomIncrementalCteBody(_CustomIncrementalBase):
    """A refresh body can't start with WITH, so the model SQL goes inside the USING subquery."""

    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield {"sources.yml": SOURCES, "orders_ci.sql": _ci_model(body=CTE_BODY)}

    def test_cte_model_builds_and_refreshes(self, project):
        project.run_sql(f"insert into {_orders(project)} values (1, 10), (2, 20)")
        refresh_dynamic_table(project, "orders_ci")
        assert _rows(project, "orders_ci") == [(1, 10.0, False), (2, 20.0, False)]


LABEL_COLUMNS = ["o.order_id", "o.amount", "o.amount::varchar(10) as label", IS_DELETED]


class TestCustomIncrementalCreateOrAlterSchemaChanges(_CustomIncrementalBase):
    """With the flag on, CREATE OR ALTER applies a widened or dropped column in place; a reorder or
    a narrowed type fails with dbt's --full-refresh hint, and --full-refresh recovers.
    """

    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield {
            "sources.yml": SOURCES,
            "orders_ci.sql": _ci_model(columns=LABEL_COLUMNS),
        }

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"flags": {"snowflake_dynamic_table_create_or_alter": True}}

    @pytest.mark.parametrize(
        "columns, label_type",
        [
            (
                [
                    "o.order_id",
                    "o.amount",
                    "o.amount::varchar(20) as label",
                    IS_DELETED,
                ],
                "VARCHAR(20)",
            ),
            (["o.order_id", "o.amount", IS_DELETED], None),
        ],
        ids=["widen", "drop"],
    )
    def test_applied_in_place(self, project, columns, label_type):
        created_on = _created_on(project, "orders_ci")
        update_model(project, "orders_ci", _ci_model(columns=columns))
        run_dbt(["run"])
        assert _created_on(project, "orders_ci") == created_on
        assert _column_types(project, "orders_ci").get("LABEL") == label_type

    @pytest.mark.parametrize(
        "columns, expected_names",
        [
            (
                [
                    "o.order_id",
                    "o.amount::varchar(10) as label",
                    "o.amount",
                    IS_DELETED,
                ],
                ["ORDER_ID", "LABEL", "AMOUNT", "IS_DELETED"],
            ),
            (
                ["o.order_id", "o.amount", "o.amount::varchar(5) as label", IS_DELETED],
                ["ORDER_ID", "AMOUNT", "LABEL", "IS_DELETED"],
            ),
        ],
        ids=["reorder", "narrow"],
    )
    def test_fails_with_the_full_refresh_hint_then_recovers(
        self, project, columns, expected_names
    ):
        update_model(project, "orders_ci", _ci_model(columns=columns))
        _, logs = run_dbt_and_capture(["run"], expect_pass=False)
        assert "--full-refresh" in logs
        run_dbt(["run", "--full-refresh"])
        assert list(_column_types(project, "orders_ci")) == expected_names


class TestCustomIncrementalNoChangeTracking(_CustomIncrementalBase):
    """Column discovery reads CHANGES, which needs change tracking on the source; Snowflake's error
    is surfaced as is (same as dbt Fusion)."""

    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield {
            "sources.yml": SOURCES,
            "orders_ci.sql": _ci_model(source="untracked"),
        }

    @pytest.fixture(scope="function", autouse=True)
    def setup(self, project):
        project.run_sql(f"create schema if not exists {project.database}.{project.test_schema}")
        project.run_sql(
            f"create or replace table {project.database}.{project.test_schema}.untracked"
            " (order_id number, amount number(10,2))"
        )
        yield
        project.run_sql(f"drop schema if exists {project.test_schema} cascade")

    def test_fails_in_discovery_without_creating_the_table(self, project):
        _, logs = run_dbt_and_capture(["run"], expect_pass=False)
        assert "091930" in logs
        assert not project.run_sql(
            f"show dynamic tables like 'ORDERS_CI' in schema"
            f" {project.database}.{project.test_schema}",
            fetch="all",
        )


class TestCustomIncrementalValidation(_CustomIncrementalBase):
    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield {
            "sources.yml": SOURCES,
            "orders_ci.sql": _ci_model(refresh_using={**MERGE_ON_ORDER_ID, "unique_key": None}),
        }

    @pytest.fixture(scope="function", autouse=True)
    def setup(self, project):
        _create_orders(project)
        yield
        project.run_sql(f"drop schema if exists {project.test_schema} cascade")

    def test_merge_without_unique_key_fails(self, project):
        _, logs = run_dbt_and_capture(["run"], expect_pass=False)
        assert "requires `snowflake.refresh_using.unique_key`" in logs


REFRESH_USING_ON_REGULAR_DT = f"""
{{{{ config(
    materialized='dynamic_table',
    snowflake_warehouse='{WAREHOUSE}',
    snowflake={{'refresh_using': {{'strategy': 'merge', 'unique_key': 'order_id'}}}},
    scheduler='disable',
) }}}}
select order_id, amount, false as is_deleted from {{{{ source('raw', 'orders') }}}}
"""


class TestCustomIncrementalRefreshUsingWithoutCI(_CustomIncrementalBase):
    """A `snowflake.refresh_using` block only applies to a CI DT, so a regular one fails."""

    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield {"sources.yml": SOURCES, "orders_ci.sql": REFRESH_USING_ON_REGULAR_DT}

    @pytest.fixture(scope="function", autouse=True)
    def setup(self, project):
        _create_orders(project)
        yield
        project.run_sql(f"drop schema if exists {project.test_schema} cascade")

    def test_fails_without_creating_the_table(self, project):
        _, logs = run_dbt_and_capture(["run"], expect_pass=False)
        assert "only applies with refresh_mode='CUSTOM_INCREMENTAL'" in logs
        assert not project.run_sql(
            "show dynamic tables like 'ORDERS_CI' in schema"
            f" {project.database}.{project.test_schema}",
            fetch="all",
        )


class TestCustomIncrementalEveryColumnExcluded(_CustomIncrementalBase):
    """With every column excluded from the update, the merge has no `when matched then update`, so
    a matched row is left as it is."""

    @pytest.fixture(scope="class", autouse=True)
    def models(self):
        yield {
            "sources.yml": SOURCES,
            "orders_ci.sql": _ci_model(
                refresh_using={
                    **MERGE_ON_ORDER_ID,
                    "merge_exclude_columns": ["order_id", "amount", "is_deleted"],
                }
            ),
        }

    def test_matched_row_is_left_alone(self, project):
        project.run_sql(f"insert into {_orders(project)} values (1, 10)")
        refresh_dynamic_table(project, "orders_ci")
        project.run_sql(f"update {_orders(project)} set amount = 11 where order_id = 1")
        project.run_sql(f"insert into {_orders(project)} values (2, 20)")
        refresh_dynamic_table(project, "orders_ci")
        assert _rows(project, "orders_ci") == [(1, 10.0, False), (2, 20.0, False)]
