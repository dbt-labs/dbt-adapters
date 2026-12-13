from dbt.tests.adapter.simple_seed.test_seed import BaseSeedNullValues, BaseTestEmptySeed


class TestBigQueryEmptySeed(BaseTestEmptySeed):
    pass


class TestSparkSeedNullValues(BaseSeedNullValues):
    pass
