# dbt-redshift

The Redshift adapter for dbt.

Starting with 2.x, `dbt-redshift` ships no code of its own. It is an empty package that
requires `dbt>=2.1.1` and `dbt-core>=2`, so `pip install dbt-core dbt-redshift` installs dbt v2
with the Redshift adapter included.

For dbt v1, pin a 1.x release: `pip install "dbt-core<2" "dbt-redshift<2"`.
