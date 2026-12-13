"""Unit tests for binding rendering in SessionConnectionWrapper.

SparkSession is mocked, so these tests only inspect the SQL text the wrapper
would hand to Spark; no Spark session or database is started.
"""

import unittest
from unittest import mock

from pyhive.hive import HiveParamEscaper

from dbt.adapters.spark.session import Connection, SessionConnectionWrapper

# The statement shape rendered by spark__load_csv_rows for a two-column seed row
SEED_INSERT_SQL = "insert into seed_null values (cast(%s as string),cast(%s as string))"


class TestSessionBindings(unittest.TestCase):
    def _rendered_sql(self, sql, bindings):
        """Execute through the session wrapper and return the SQL handed to Spark."""
        with mock.patch("dbt.adapters.spark.session.SparkSession") as spark_session:
            wrapper = SessionConnectionWrapper(Connection()).cursor()
            wrapper.execute(sql, bindings)
        session = spark_session.builder.enableHiveSupport.return_value.getOrCreate.return_value
        session.sql.assert_called_once()
        return session.sql.call_args.args[0]

    def test_none_binding_is_rendered_as_sql_null(self):
        sql = self._rendered_sql(SEED_INSERT_SQL, ["empty", None])
        self.assertEqual(
            sql,
            "insert into seed_null values (cast('empty' as string),cast(NULL as string))",
        )

    def test_string_none_binding_stays_a_string(self):
        sql = self._rendered_sql(SEED_INSERT_SQL, ["stringnone", "None"])
        self.assertEqual(
            sql,
            "insert into seed_null values (cast('stringnone' as string),cast('None' as string))",
        )

    def test_quotes_and_backslashes_are_escaped(self):
        sql = self._rendered_sql(SEED_INSERT_SQL, ["''", "back\\slash"])
        self.assertEqual(
            sql,
            "insert into seed_null values "
            "(cast('\\'\\'' as string),cast('back\\\\slash' as string))",
        )

    def test_rendering_matches_pyhive_used_by_thrift_and_http(self):
        bindings = [None, "None", "''", "it's", "back\\slash", "line\nbreak\ttab\r"]
        sql = "select " + ",".join(["%s"] * len(bindings))
        expected = sql % HiveParamEscaper().escape_args(bindings)
        self.assertEqual(self._rendered_sql(sql, bindings), expected)
