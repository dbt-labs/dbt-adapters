"""Render the BigQuery JavaScript function macros and check the `OPTIONS(library=[...])` clause.

BigQuery loads external JavaScript libraries through `OPTIONS(library=[...])`, which sits between
`LANGUAGE js` and `AS`. `bigquery__get_function_javascript_options` renders the
`external_libraries` function config there, and renders nothing when it is unset.
"""

import re

import pytest
from jinja2 import Environment, FileSystemLoader

MACROS_DIR = "src/dbt/include/bigquery/macros/materializations/functions"
RELATION = "`proj`.`analytics`.`fuzzy_match`"
LIBRARIES = [
    "gs://analytics-udfs/fuzzball.umd.min.js",
    "gs://analytics-udfs/lodash.min.js",
]
OPTIONS = (
    'OPTIONS(library = ["gs://analytics-udfs/fuzzball.umd.min.js", '
    '"gs://analytics-udfs/lodash.min.js"])'
)


def _normalize(sql):
    return re.sub(r"\s+", " ", str(sql)).strip()


class _Relation:
    def render(self):
        return RELATION


@pytest.fixture
def jinja_env():
    return Environment(loader=FileSystemLoader(MACROS_DIR), extensions=["jinja2.ext.do"])


@pytest.fixture
def context():
    # The `get_function_javascript_options` and `scalar_function_volatility_javascript`
    # dispatchers live in dbt-adapters' global_project package, outside this loader, so they
    # are context globals. The options dispatcher is pointed at the real BigQuery macro below.
    return {
        "model": {
            "returns": {"data_type": "float64"},
            "compiled_code": "return fuzzball.ratio(a, b);",
            "config": {},
        },
        "formatted_scalar_function_args_sql": lambda: "a string, b string",
        "scalar_function_volatility_javascript": lambda: "",
        "return": lambda value: value,
    }


def _scalar_js_module(jinja_env, context):
    # Template globals are copied at load time, so register these before loading scalar_js.sql.
    # The options dispatcher resolves lazily because its target lives in scalar_js.sql itself.
    modules = {}
    context["get_function_javascript_options"] = lambda: modules[
        "scalar_js"
    ].bigquery__get_function_javascript_options()
    context["bigquery__get_function_body"] = jinja_env.get_template(
        "scalar.sql", globals=context
    ).module.bigquery__get_function_body
    modules["scalar_js"] = jinja_env.get_template("scalar_js.sql", globals=context).module
    return modules["scalar_js"]


class TestBigQueryJSFunctionLibraryOptions:
    def test_options_render_libraries(self, jinja_env, context):
        context["model"]["config"] = {"external_libraries": LIBRARIES}
        module = _scalar_js_module(jinja_env, context)
        assert _normalize(module.bigquery__get_function_javascript_options()) == OPTIONS

    def test_options_empty_without_libraries(self, jinja_env, context):
        module = _scalar_js_module(jinja_env, context)
        assert _normalize(module.bigquery__get_function_javascript_options()) == ""

    def test_scalar_places_options_between_language_and_body(self, jinja_env, context):
        context["model"]["config"] = {"external_libraries": LIBRARIES}
        module = _scalar_js_module(jinja_env, context)
        sql = _normalize(module.bigquery__scalar_function_javascript(_Relation()))
        assert sql.startswith(f"CREATE OR REPLACE FUNCTION {RELATION}")
        assert f"LANGUAGE js {OPTIONS} AS r'''" in sql

    def test_scalar_without_libraries_has_no_options(self, jinja_env, context):
        module = _scalar_js_module(jinja_env, context)
        sql = _normalize(module.bigquery__scalar_function_javascript(_Relation()))
        assert "OPTIONS" not in sql
        assert "LANGUAGE js AS r'''" in sql
