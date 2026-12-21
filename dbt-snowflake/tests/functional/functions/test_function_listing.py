import pytest

from dbt.tests.adapter.functions.files import MY_UDF_YML
from dbt.tests.util import run_dbt_and_capture
from tests.functional.functions.files import MY_UDF_SQL


@pytest.fixture(scope="class")
def models():
    return {"item.sql": "select 1 as id"}


class TestListingWithoutFunctions:
    def test_skips_function_listing(self, project):
        _, logs = run_dbt_and_capture(["--debug", "run"])
        assert "show objects in " in logs.lower()
        assert "show user functions in " not in logs.lower()


class TestListingWithFunctions:
    @pytest.fixture(scope="class")
    def functions(self):
        return {
            "price_for_xlarge.sql": MY_UDF_SQL,
            "price_for_xlarge.yml": MY_UDF_YML,
        }

    @pytest.mark.parametrize("cache_flag", ["--cache-selected-only", "--no-populate-cache"])
    def test_lists_functions_when_only_model_selected(self, project, cache_flag):
        _, logs = run_dbt_and_capture(["--debug", cache_flag, "run", "--select", "item"])
        assert "show user functions in " in logs.lower()
