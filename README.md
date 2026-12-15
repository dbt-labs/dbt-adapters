# dbt-adapters (v2_adapters)

Packaging for the 2.x `dbt-snowflake`, `dbt-bigquery` and `dbt-redshift` distributions.
Each is an empty package requiring `dbt` and `dbt-core>=2`. The adapter code lives in the dbt v2 engine.

v1 adapter code stays on `main`.

## Releasing

Run the **Release v2 adapters** workflow (`.github/workflows/release_v2.yml`) via `workflow_dispatch`.
It currently publishes to TestPyPI only.
