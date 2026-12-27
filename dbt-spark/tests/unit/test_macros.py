import unittest
from unittest import mock
import re
from jinja2 import Environment, FileSystemLoader


class TestSparkMacros(unittest.TestCase):
    def setUp(self):
        self.jinja_env = Environment(
            loader=FileSystemLoader("src/dbt/include/spark/macros"),
            extensions=[
                "jinja2.ext.do",
            ],
        )

        self.config = {}
        self.default_context = {
            "validation": mock.Mock(),
            "model": mock.Mock(),
            "exceptions": mock.Mock(),
            "config": mock.Mock(),
            "adapter": mock.Mock(),
            "return": lambda r: r,
        }
        self.default_context["config"].get = lambda key, default=None, **kwargs: self.config.get(
            key, default
        )

    def __get_template(self, template_filename):
        return self.jinja_env.get_template(template_filename, globals=self.default_context)

    def __run_macro(self, template, name, temporary, relation, sql):
        self.default_context["model"].alias = relation

        def dispatch(macro_name, macro_namespace=None, packages=None):
            return getattr(template.module, f"spark__{macro_name}")

        self.default_context["adapter"].dispatch = dispatch

        value = getattr(template.module, name)(temporary, relation, sql)
        return re.sub(r"\s\s+", " ", value)

    def test_macros_load(self):
        self.jinja_env.get_template("adapters.sql")

    def test_macros_create_table_as(self):
        template = self.__get_template("adapters.sql")
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()

        self.assertEqual(sql, "create table my_table as select 1")

    def test_macros_create_table_as_file_format(self):
        template = self.__get_template("adapters.sql")

        self.config["file_format"] = "delta"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(sql, "create or replace table my_table using delta as select 1")

        self.config["file_format"] = "hudi"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(sql, "create table my_table using hudi as select 1")

    def test_macros_create_table_as_options(self):
        template = self.__get_template("adapters.sql")

        self.config["file_format"] = "delta"
        self.config["options"] = {"compression": "gzip"}
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql,
            'create or replace table my_table using delta options (compression "gzip" ) as select 1',
        )

        self.config["file_format"] = "hudi"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql, 'create table my_table using hudi options (compression "gzip" ) as select 1'
        )

    def test_macros_create_table_as_hudi_options(self):
        template = self.__get_template("adapters.sql")

        self.config["file_format"] = "hudi"
        self.config["unique_key"] = "id"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1 as id"
        ).strip()
        self.assertEqual(
            sql, 'create table my_table using hudi options (primaryKey "id" ) as select 1 as id'
        )

        self.config["file_format"] = "hudi"
        self.config["unique_key"] = "id"
        self.config["options"] = {"primaryKey": "id"}
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1 as id"
        ).strip()
        self.assertEqual(
            sql, 'create table my_table using hudi options (primaryKey "id" ) as select 1 as id'
        )

        self.config["file_format"] = "hudi"
        self.config["unique_key"] = "uuid"
        self.config["options"] = {"primaryKey": "id"}
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1 as id"
        )
        self.assertIn("mock.raise_compiler_error()", sql)

    def test_macros_create_table_as_partition(self):
        template = self.__get_template("adapters.sql")

        self.config["partition_by"] = "partition_1"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(sql, "create table my_table partitioned by (partition_1) as select 1")

    def test_macros_create_table_as_partitions(self):
        template = self.__get_template("adapters.sql")

        self.config["partition_by"] = ["partition_1", "partition_2"]
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql, "create table my_table partitioned by (partition_1,partition_2) as select 1"
        )

    def test_macros_create_table_as_cluster(self):
        template = self.__get_template("adapters.sql")

        self.config["clustered_by"] = "cluster_1"
        self.config["buckets"] = "1"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql, "create table my_table clustered by (cluster_1) into 1 buckets as select 1"
        )

    def test_macros_create_table_as_clusters(self):
        template = self.__get_template("adapters.sql")

        self.config["clustered_by"] = ["cluster_1", "cluster_2"]
        self.config["buckets"] = "1"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql,
            "create table my_table clustered by (cluster_1,cluster_2) into 1 buckets as select 1",
        )

    def test_macros_create_table_as_location(self):
        template = self.__get_template("adapters.sql")

        self.config["location_root"] = "/mnt/root"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(sql, "create table my_table location '/mnt/root/my_table' as select 1")

    def test_macros_create_table_as_comment(self):
        template = self.__get_template("adapters.sql")

        self.config["persist_docs"] = {"relation": True}
        self.default_context["model"].description = "Description Test"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(sql, "create table my_table comment 'Description Test' as select 1")

    def test_macros_create_table_as_all(self):
        template = self.__get_template("adapters.sql")

        self.config["file_format"] = "delta"
        self.config["location_root"] = "/mnt/root"
        self.config["partition_by"] = ["partition_1", "partition_2"]
        self.config["clustered_by"] = ["cluster_1", "cluster_2"]
        self.config["buckets"] = "1"
        self.config["persist_docs"] = {"relation": True}
        self.default_context["model"].description = "Description Test"

        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql,
            "create or replace table my_table using delta partitioned by (partition_1,partition_2) clustered by (cluster_1,cluster_2) into 1 buckets location '/mnt/root/my_table' comment 'Description Test' as select 1",
        )

        self.config["file_format"] = "hudi"
        sql = self.__run_macro(
            template, "spark__create_table_as", False, "my_table", "select 1"
        ).strip()
        self.assertEqual(
            sql,
            "create table my_table using hudi partitioned by (partition_1,partition_2) clustered by (cluster_1,cluster_2) into 1 buckets location '/mnt/root/my_table' comment 'Description Test' as select 1",
        )

    def test_macros_alter_column_type_quotes_column_name(self):
        statements = []

        def statement(*args, caller=None, **kwargs):
            statements.append(caller())
            return ""

        self.default_context["statement"] = statement
        self.default_context["adapter"].quote = lambda identifier: f"<quoted {identifier}>"
        template = self.__get_template("adapters.sql")

        template.module.spark__alter_column_type("my_table", "a`b", "string")

        self.assertEqual(
            re.sub(r"\s\s+", " ", statements[0]).strip(),
            "alter table my_table alter column <quoted a`b> type string;",
        )

    def __run_alter_column_comment(self, column_names):
        # the loaded template keeps its globals, so reuse one mock across subtests
        run_query = self.default_context.setdefault("run_query", mock.Mock(return_value=""))
        run_query.reset_mock()
        self.default_context["log"] = mock.Mock(return_value="")
        self.default_context["validation"] = mock.MagicMock()
        template = self.__get_template("adapters.sql")

        column_dict = {name: {"description": "docs", "quote": False} for name in column_names}
        template.module.spark__alter_column_comment("my_table", column_dict)

        return [re.sub(r"\s+", " ", c.args[0]).strip() for c in run_query.call_args_list]

    def test_macros_alter_column_comment_parquet(self):
        self.config["file_format"] = "parquet"

        self.assertEqual(
            self.__run_alter_column_comment(["id", "name"]),
            [
                "alter table my_table change column id comment 'docs';",
                "alter table my_table change column name comment 'docs';",
            ],
        )

    def test_macros_alter_column_comment_parquet_skips_partition_columns(self):
        self.config["file_format"] = "parquet"

        for partition_by in (["ds"], ["DS"], "ds", "`ds`"):
            with self.subTest(partition_by=partition_by):
                self.config["partition_by"] = partition_by

                self.assertEqual(
                    self.__run_alter_column_comment(["id", "Ds"]),
                    ["alter table my_table change column id comment 'docs';"],
                )

    def test_macros_alter_column_comment_delta_keeps_partition_columns(self):
        self.config["file_format"] = "delta"
        self.config["partition_by"] = ["ds"]

        self.assertEqual(
            self.__run_alter_column_comment(["id", "ds"]),
            [
                "alter table my_table change column id comment 'docs';",
                "alter table my_table change column ds comment 'docs';",
            ],
        )
