# dbt-bigquery

The BigQuery adapter for dbt.

Starting with 2.x, `dbt-bigquery` ships no code of its own. It is an empty package that
requires `dbt>=2.1.1` and `dbt-core>=2`, so `pip install dbt-core dbt-bigquery` installs dbt v2
with the BigQuery adapter included.

For dbt v1, pin a 1.x release: `pip install "dbt-core<2" "dbt-bigquery<2"`.
