from typing import Optional

import pytest
from dbt.tests.util import run_dbt, run_dbt_and_capture, write_file

# The dbt runner needs TRUE filter access to run DML (incremental inserts and merges)
# on a table that has row access policies, so every model keeps an all-rows policy.
_ALL_ROWS = "{'name': 'all_rows', 'filter_using': 'TRUE', 'grantees': ['allAuthenticatedUsers']}"
_ID_ONE = "{'name': 'id_one', 'filter_using': 'id = 1', 'grantees': [env_var('DBT_TEST_USER_3')]}"


def _model(materialized: str, policies: Optional[str]) -> str:
    """Render a model. policies=None leaves the row_access_policies key out entirely."""
    policies_config = "" if policies is None else f", row_access_policies={policies}"
    return f"""
{{{{ config(materialized='{materialized}'{policies_config}) }}}}
select 1 as id union all select 2 as id
"""


class BaseRowAccessPolicies:
    def policy_names(self, project, table_name):
        sql = f"""
        select row_access_policy_name
        from `{project.database}`.`{project.test_schema}`.INFORMATION_SCHEMA.ROW_ACCESS_POLICIES
        where table_name = '{table_name}'
        order by row_access_policy_name
        """
        return [row[0] for row in project.run_sql(sql, fetch="all")]


class TestRowAccessPoliciesTable(BaseRowAccessPolicies):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "rap_table.sql": _model("table", f"[{_ALL_ROWS}, {_ID_ONE}]"),
            "rap_table_unmanaged.sql": "{{ config(materialized='table') }} select 1 as id",
        }

    def test_policies_are_reapplied_on_every_rebuild(self, project):
        for _ in range(2):
            run_dbt(["run"])
            assert self.policy_names(project, "rap_table") == ["all_rows", "id_one"]
            assert self.policy_names(project, "rap_table_unmanaged") == []

        # With the key removed dbt stops managing policies, but BigQuery itself drops every
        # policy when CREATE OR REPLACE TABLE rebuilds the table.
        write_file(_model("table", None), project.project_root, "models", "rap_table.sql")
        run_dbt(["run", "--select", "rap_table"])
        assert self.policy_names(project, "rap_table") == []


class TestRowAccessPoliciesIncremental(BaseRowAccessPolicies):
    @pytest.fixture(scope="class")
    def models(self):
        return {"rap_incremental.sql": _model("incremental", f"[{_ALL_ROWS}]")}

    def _set_policies(self, project, policies: Optional[str]):
        write_file(
            _model("incremental", policies), project.project_root, "models", "rap_incremental.sql"
        )

    def test_policies_are_reconciled(self, project):
        # A table whose only policy is dbt-managed must survive repeated incremental runs.
        run_dbt(["run"])
        run_dbt(["run"])
        assert self.policy_names(project, "rap_incremental") == ["all_rows"]

        self._set_policies(project, f"[{_ALL_ROWS}, {_ID_ONE}]")
        run_dbt(["run"])
        assert self.policy_names(project, "rap_incremental") == ["all_rows", "id_one"]

        # Policies dropped from the config are dropped from the table.
        self._set_policies(project, f"[{_ALL_ROWS}]")
        run_dbt(["run"])
        assert self.policy_names(project, "rap_incremental") == ["all_rows"]

        # Removing the key stops dbt from managing policies, like removing `grants`:
        # an incremental run keeps whatever policies the table already has.
        self._set_policies(project, None)
        run_dbt(["run"])
        assert self.policy_names(project, "rap_incremental") == ["all_rows"]

        # An empty list removes every policy, including the last one.
        self._set_policies(project, "[]")
        run_dbt(["run"])
        assert self.policy_names(project, "rap_incremental") == []

        run_dbt(["run", "--full-refresh"])
        assert self.policy_names(project, "rap_incremental") == []


class TestRowAccessPoliciesInvalid:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "rap_view.sql": _model("view", f"[{_ALL_ROWS}]"),
            "rap_bad_name.sql": _model(
                "table", "[{'name': 'bad-name', 'filter_using': 'TRUE', 'grantees': ['x']}]"
            ),
        }

    def test_view_is_rejected(self, project):
        _, out = run_dbt_and_capture(["run", "--select", "rap_view"], expect_pass=False)
        assert "row_access_policies is only supported on table and incremental models" in out

    def test_invalid_policy_name_is_rejected(self, project):
        _, out = run_dbt_and_capture(["run", "--select", "rap_bad_name"], expect_pass=False)
        assert "Invalid row access policy name 'bad-name'" in out


class TestRowAccessPoliciesEmptyListOnViews:
    @pytest.fixture(scope="class")
    def models(self):
        # A folder-level `+row_access_policies: []` reaches views too. That must not fail,
        # since a view never carries policies of its own.
        return {"rap_empty_view.sql": _model("view", "[]")}

    def test_empty_list_is_allowed_on_views(self, project):
        run_dbt(["run"])
