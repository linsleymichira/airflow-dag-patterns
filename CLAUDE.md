# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

An Airflow 3 reference repo demonstrating six orchestration patterns end-to-end on a laptop: one hand-written extract+load DAG (`nyc_311_pipeline`), a config-driven DAG factory that generates peers from YAML, and one multi-Asset-triggered dbt transform DAG. Stack is Astro Runtime 3.2-4 + dbt-core + DuckDB, so the whole thing runs with no cloud accounts or credentials. Source data is the public NYC 311 Socrata API. `README.md` is the deep-dive (design-decision rationale, hiring-manager Q&A). CLAUDE.md is the operational map.

## Commands

Full run (needs Astro CLI + Docker):
```bash
astro dev start          # Airflow + Postgres in Docker, http://localhost:8080 (admin/admin)
astro dev parse          # static import check on every DAG file, no Docker services
astro dev restart        # after code changes
```

Tests (no Docker, bare Python):
```bash
pip install "apache-airflow==3.0.*" "apache-airflow-providers-standard" pytest
pip install -r requirements.txt
pytest tests/dags/ -v                                        # all DAG import + count tests
pytest tests/dags/test_dag_imports.py::test_total_dag_count  # a single test
```
CI (`.github/workflows/ci.yml`) runs exactly `pytest tests/dags/ -v` on Python 3.12 with `AIRFLOW_HOME=$GITHUB_WORKSPACE`. There is no separate lint step.

dbt (run from inside the container, or locally with deps installed):
```bash
cd dbt_project && dbt build --profiles-dir . --project-dir .
```

Inspect the DuckDB output:
```bash
docker exec -it $(docker ps -qf name=scheduler) duckdb /usr/local/airflow/include/nyc_311.duckdb
```

## Airflow 3 import conventions (do not regress to 2.x paths)

DAG code imports from the Airflow 3 Task SDK and the split-out `standard` provider. Match these exactly. Airflow 2 tutorial imports (`airflow.decorators`, `airflow.operators.bash`, `airflow.sensors.python`) are wrong here.

- `from airflow.sdk import Asset, Variable, dag, task`
- `from airflow.providers.standard.operators.bash import BashOperator`
- `from airflow.providers.standard.sensors.python import PythonSensor`

## Two freshness rules

- `dags/nyc_311_pipeline.py::_check_freshness` passes when the dataset's latest `:updated_at` is after the interval start and at least `nyc_311_min_new_rows` rows (Airflow Variable, default 1) changed since then.
- The factory's rule in `dags/factories/source_factory.py` is simpler: the source's latest timestamp is newer than the interval start. A source that publishes in batches sets `soft_fail: true`, so a sensor timeout is skipped instead of failed, and `stall_after_days`, so a skip past that age logs a `source_publication_stall` line from `on_skipped_callback`.
- Collisions window on `:updated_at`, not `crash_date`. The crash date is always weeks behind, so an event-date window never loads anything on schedule. `stg_collisions` reads `crash_date` from the JSON payload.

## Schedules use CronDataIntervalTimetable on purpose

A bare `"@daily"` in Airflow 3 gives a zero-length interval, so the extract asks for an empty range and loads nothing while the run succeeds. Every ingest DAG uses `CronDataIntervalTimetable`, and `test_ingest_dags_cover_a_real_interval` guards it. Do not simplify it back to a string.

## DuckDB has one writer

Every load task and `dbt_build` run in the one-slot `duckdb` pool, created from `airflow_settings.yaml` by `astro dev start`. Outside Astro, create it with `airflow pools set duckdb 1 "one writer"`, or those tasks never start.

## Asset wiring is string-coupled across files

Data-aware scheduling is keyed on Asset URI strings, defined independently in multiple files. Renaming a URI in one place silently breaks the trigger.

- Producers: `load_to_duckdb` outlets `Asset("raw_311")`, and the factory outlets `Asset(asset_uri)` per source (`raw_collisions`, `raw_noise`).
- Consumer: `dags/nyc_311_dbt.py` subscribes with `schedule=(RAW_311_ASSET | RAW_COLLISIONS_ASSET | RAW_NOISE_ASSET)`.
- Semantics matter: `|` is OR (fire when ANY source lands). A list `[a, b, c]` would be AND (wait for ALL). The dbt DAG wants OR, hence the `|` operator, not a list.

## The DAG factory and its test contract

`source_factory.py` calls `register_dags()` at module import, which loops `include/sources.yaml` and assigns each generated DAG into `globals()[f"{name}_pipeline"]` so the scheduler discovers it. Adding a source is a ~6-line YAML edit plus a dbt staging model, no new Python file.

`tests/dags/test_dag_imports.py` enforces this and will catch a silently-skipped factory entry:
- `test_total_dag_count` asserts total DAGs `== 2 + len(sources)`. The `2` is hardcoded (the two hand-written DAGs).
- `test_hand_written_dags_loaded` asserts a hardcoded `{"nyc_311_pipeline", "nyc_311_dbt"}`.

Consequence: adding a **source** needs no test change. Adding a **new hand-written DAG** breaks `test_total_dag_count` (the hardcoded `2 +`) until you bump it, and should also be added to the `test_hand_written_dags_loaded` set.

## Two load schemas by design

- Hand-written `nyc_311_pipeline` writes typed columns into `raw_311.complaints` (created_date, closed_date, borough, ...) plus a `raw` JSON column.
- Factory peers write a generic 3-column shape into `raw_<asset>.records`: `(<primary_key>, freshness_at, raw JSON)`. The typed projection is deferred to dbt staging, which keeps the factory source-agnostic.

Both use `INSERT OR REPLACE` on the natural key for idempotency, so a rerun of the same `data_interval` reproduces the same rows.

## dbt layer

One dbt DAG for all sources. Each run builds `--select source:<asset>+` for the Assets that triggered it, so Asset names must match the source names in `_sources.yml`. A manual run has no trigger and builds everything. Lineage lives in dbt, not Airflow, on purpose. `dbt_project/profiles.yml` targets DuckDB via `{{ env_var('AIRFLOW_HOME', ...) }}/include/nyc_311.duckdb` and is committed (no secrets, local file path). `mart_complaints_daily` is incremental with `delete+insert` on `complaint_date`, and it rebuilds every day that has rows loaded since the last build. There is no `packages.yml`. If one is added, `dbt deps` has to run in the image too.

## AIRFLOW_HOME is the anchor path

Everything resolves relative to `AIRFLOW_HOME` (default `/usr/local/airflow` in-container): the DuckDB file, `include/sources.yaml`, and the dbt profile all read it. CI sets it to the workspace root. The DuckDB file (`include/nyc_311.duckdb`) is gitignored.

## Secrets

The Socrata app token goes in `.env` as `AIRFLOW_VAR_SOCRATA_APP_TOKEN`, which Airflow reads as the Variable `socrata_app_token`. Code reads it via `Variable.get("socrata_app_token", default="")`. The Astro CLI does not expand `${VAR}` in `airflow_settings.yaml`, so do not route it through there. Never hardcode it. The DAG runs without a token (lower rate limit).

## Test path shim

`conftest.py` prepends repo root and `include/` to `sys.path` so `from include.callbacks import ...` resolves under bare pytest. Astro Runtime does this automatically in-container. CI and local pytest do not, so the shim is required for the import tests to pass outside Docker.

<!-- SPECKIT START -->
Active Spec Kit feature: **Cross-Source Daily Mart** (`specs/001-cross-source-mart/`).
For technologies, project structure, and the design, read the plan at
`specs/001-cross-source-mart/plan.md` (with `research.md`, `data-model.md`,
`contracts/`, and `quickstart.md` alongside it).
<!-- SPECKIT END -->
