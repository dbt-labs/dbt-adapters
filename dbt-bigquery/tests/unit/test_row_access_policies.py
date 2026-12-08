from unittest.mock import MagicMock

import pytest
from dbt_common.exceptions import CompilationError

from dbt.adapters.bigquery import BigQueryAdapter
from dbt.adapters.bigquery.relation_configs import RowAccessPolicyConfig

RELATION = "`project`.`dataset`.`my_table`"


def _policy(name="p1", filter_using="TRUE", grantees=("user:a@example.com",)):
    return {"name": name, "filter_using": filter_using, "grantees": list(grantees)}


class TestRowAccessPolicyConfigParse:
    def test_none_means_unmanaged(self):
        assert RowAccessPolicyConfig.parse_list(None) is None

    def test_empty_list_is_kept(self):
        assert RowAccessPolicyConfig.parse_list([]) == []

    def test_parses_policies(self):
        policies = RowAccessPolicyConfig.parse_list(
            [
                _policy("all_rows", "TRUE", ["serviceAccount:dbt@p.iam.gserviceaccount.com"]),
                _policy("emea", "region = 'EMEA'", ["group:emea@example.com"]),
            ]
        )
        assert [p.name for p in policies] == ["all_rows", "emea"]
        assert policies[1].filter_using == "region = 'EMEA'"
        assert policies[1].grantees == ["group:emea@example.com"]

    def test_string_grantee_is_coerced_to_list(self):
        (policy,) = RowAccessPolicyConfig.parse_list(
            [{"name": "p1", "filter_using": "TRUE", "grantees": "user:a@example.com"}]
        )
        assert policy.grantees == ["user:a@example.com"]

    @pytest.mark.parametrize(
        "raw",
        [
            {"name": "p1", "filter_using": "TRUE", "grantees": ["user:a@example.com"]},
            "p1",
        ],
    )
    def test_non_list_raises(self, raw):
        with pytest.raises(CompilationError, match="expected a list"):
            RowAccessPolicyConfig.parse_list(raw)

    @pytest.mark.parametrize(
        "entry",
        [
            {"filter_using": "TRUE", "grantees": ["user:a@example.com"]},
            {"name": "p1", "grantees": ["user:a@example.com"]},
            {"name": "p1", "filter_using": "TRUE"},
            {"name": "p1", "filter_using": "TRUE", "grantees": [1]},
            "not a dict",
        ],
    )
    def test_missing_or_mistyped_keys_raise(self, entry):
        with pytest.raises(CompilationError, match="Invalid row_access_policies entry"):
            RowAccessPolicyConfig.parse_list([entry])

    @pytest.mark.parametrize("name", ["1policy", "has-dash", "has space", "", "a" * 257])
    def test_invalid_name_raises(self, name):
        with pytest.raises(CompilationError, match="Invalid row access policy name"):
            RowAccessPolicyConfig.parse_list([_policy(name=name)])

    def test_max_length_name_is_allowed(self):
        (policy,) = RowAccessPolicyConfig.parse_list([_policy(name="a" * 256)])
        assert len(policy.name) == 256

    def test_empty_filter_raises(self):
        with pytest.raises(CompilationError, match="non-empty filter_using"):
            RowAccessPolicyConfig.parse_list([_policy(filter_using="  ")])

    @pytest.mark.parametrize("grantees", [[], [""], ["user:a@example.com", " "]])
    def test_empty_grantees_raise(self, grantees):
        with pytest.raises(CompilationError, match="at least one non-empty grantee"):
            RowAccessPolicyConfig.parse_list([_policy(grantees=grantees)])

    def test_duplicate_names_raise_case_insensitively(self):
        with pytest.raises(CompilationError, match="duplicate policy name"):
            RowAccessPolicyConfig.parse_list([_policy(name="p1"), _policy(name="P1")])


class TestRowAccessPolicyConfigSql:
    def test_create_or_replace_sql(self):
        policy = RowAccessPolicyConfig(
            name="emea",
            filter_using="region = 'EMEA'",
            grantees=["group:emea@example.com", "user:a@example.com"],
        )
        assert policy.create_or_replace_sql(RELATION) == (
            "CREATE OR REPLACE ROW ACCESS POLICY `emea` ON `project`.`dataset`.`my_table` "
            'GRANT TO ("group:emea@example.com", "user:a@example.com") '
            "FILTER USING (region = 'EMEA')"
        )

    def test_grantees_are_escaped(self):
        policy = RowAccessPolicyConfig(
            name="p1", filter_using="TRUE", grantees=['user:we"ird\\@example.com']
        )
        assert 'GRANT TO ("user:we\\"ird\\\\@example.com")' in policy.create_or_replace_sql(
            RELATION
        )


class TestApplyRowAccessPolicies:
    @pytest.fixture
    def adapter(self):
        adapter = BigQueryAdapter.__new__(BigQueryAdapter)
        adapter.connections = MagicMock()
        adapter.existing_policies = []

        def raw_execute(sql, *args, **kwargs):
            if "INFORMATION_SCHEMA.ROW_ACCESS_POLICIES" in sql:
                return MagicMock(), iter([(name,) for name in adapter.existing_policies])
            return MagicMock(), iter([])

        adapter.connections.raw_execute.side_effect = raw_execute
        return adapter

    @pytest.fixture
    def relation(self):
        relation = MagicMock()
        relation.database = "project"
        relation.schema = "dataset"
        relation.identifier = "my_table"
        relation.__str__ = lambda _: RELATION
        return relation

    @staticmethod
    def _statements(adapter):
        return [c.args[0] for c in adapter.connections.raw_execute.call_args_list]

    @classmethod
    def _ddl(cls, adapter):
        return [sql for sql in cls._statements(adapter) if "INFORMATION_SCHEMA" not in sql]

    def test_unset_config_is_noop(self, adapter, relation):
        adapter.apply_row_access_policies(relation, None)
        adapter.connections.raw_execute.assert_not_called()

    def test_lists_existing_policies_for_the_table(self, adapter, relation):
        adapter.apply_row_access_policies(relation, [_policy()])
        list_sql = self._statements(adapter)[0]
        assert "FROM `project`.`dataset`.INFORMATION_SCHEMA.ROW_ACCESS_POLICIES" in list_sql
        assert "WHERE table_name = 'my_table'" in list_sql

    def test_fresh_table_creates_every_policy(self, adapter, relation):
        adapter.apply_row_access_policies(relation, [_policy("p1"), _policy("p2")])
        ddl = self._ddl(adapter)
        assert len(ddl) == 2
        assert ddl[0].startswith("CREATE OR REPLACE ROW ACCESS POLICY `p1` ON " + RELATION)
        assert ddl[1].startswith("CREATE OR REPLACE ROW ACCESS POLICY `p2` ON " + RELATION)

    def test_existing_declared_policies_are_replaced_not_dropped(self, adapter, relation):
        adapter.existing_policies = ["p1"]
        adapter.apply_row_access_policies(relation, [_policy("p1")])
        ddl = self._ddl(adapter)
        assert len(ddl) == 1
        assert ddl[0].startswith("CREATE OR REPLACE ROW ACCESS POLICY `p1`")

    def test_stale_policies_are_dropped_after_creates(self, adapter, relation):
        adapter.existing_policies = ["old", "p1"]
        adapter.apply_row_access_policies(relation, [_policy("p1"), _policy("p2")])
        assert [sql.split(" ON ")[0] for sql in self._ddl(adapter)] == [
            "CREATE OR REPLACE ROW ACCESS POLICY `p1`",
            "CREATE OR REPLACE ROW ACCESS POLICY `p2`",
            "DROP ROW ACCESS POLICY IF EXISTS `old`",
        ]

    def test_name_match_is_case_insensitive(self, adapter, relation):
        adapter.existing_policies = ["P1"]
        adapter.apply_row_access_policies(relation, [_policy("p1")])
        assert not any(sql.startswith("DROP") for sql in self._ddl(adapter))

    def test_empty_list_drops_all_existing_policies(self, adapter, relation):
        adapter.existing_policies = ["p1", "p2"]
        adapter.apply_row_access_policies(relation, [])
        assert self._ddl(adapter) == [f"DROP ALL ROW ACCESS POLICIES ON {RELATION}"]

    def test_empty_list_without_existing_policies_is_noop(self, adapter, relation):
        adapter.apply_row_access_policies(relation, [])
        assert self._ddl(adapter) == []

    def test_invalid_config_raises_before_any_query(self, adapter, relation):
        with pytest.raises(CompilationError):
            adapter.apply_row_access_policies(relation, [{"name": "p1"}])
        adapter.connections.raw_execute.assert_not_called()
