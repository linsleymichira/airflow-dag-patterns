# airflow-dag-patterns

An Airflow 3 reference project that shows six production orchestration patterns on public NYC Open Data. It has one hand-written DAG to read first, a config-driven factory that builds more DAGs from YAML, and one dbt DAG that runs when new data lands.

Built entirely on public NYC Open Data (Socrata). No employer or proprietary data is used anywhere in this repo.

**Stack:** Airflow 3 on Astro Runtime 3.2-4, DuckDB, and dbt-core. Everything runs locally in Docker, with no cloud account.

> **Why this repo exists:** Airflow tutorials show you how to write *a* DAG. The harder parts are writing one that survives an on-call rotation, and writing the next fifteen without copy-paste.

---

## Architecture

```mermaid
flowchart TD
    api["NYC Open Data (Socrata API)"]
    yaml["include/sources.yaml"] -->|"read when Airflow parses the file"| factory["dags/factories/source_factory.py"]

    subgraph ref["nyc_311_pipeline (hand-written, daily)"]
        f1["freshness_sensor<br/>reschedule mode"] --> e1["extract_311<br/>bounded by data interval"] --> l1["load_to_duckdb<br/>upsert on unique_key"]
    end

    subgraph gen["Factory-generated DAGs, same three steps"]
        crash["nyc_collisions_pipeline<br/>daily"]
        noise["nyc_noise_complaints_pipeline<br/>daily"]
    end

    api --> f1
    api --> gen
    factory --> gen

    l1 --> a1(["Asset raw_311"])
    crash --> a2(["Asset raw_collisions"])
    noise --> a3(["Asset raw_noise"])

    a1 --> any{"any one<br/>updates"}
    a2 --> any
    a3 --> any
    any --> dbt["nyc_311_dbt<br/>dbt build --select source:asset+"]
    dbt --> mart(["Asset mart_complaints_daily"])

    db[("DuckDB file<br/>include/nyc_311.duckdb")]
    l1 -.-> db
    gen -.-> db
    db <-.->|"reads raw, writes models"| dbt
```

Solid arrows show what triggers or feeds what. Dotted arrows show reads and writes to the DuckDB file. Every task also sets `on_failure_callback=alert_callback` from `include/callbacks.py`. DuckDB allows one writing process at a time, so the load tasks and dbt share a one-slot Airflow pool and take turns.

---

## What it demonstrates

1. **Idempotent task design.** Each extract is bounded by `data_interval_start` and `data_interval_end`, and each load is an `INSERT OR REPLACE` on the natural key. Running the same interval again updates rows in place instead of adding duplicates.
2. **Freshness-aware scheduling.** A `PythonSensor` in `reschedule` mode checks the source before any extract runs. It polls every 5 minutes for up to 6 hours, and it gives the worker slot back between polls.
3. **Data-aware downstream (Airflow 3 Assets).** Each load task emits an Asset such as `Asset("raw_311")`. The dbt DAG is scheduled on those Assets and not on a clock, so it runs when a load finishes.
4. **Structured failure alerts.** One callback writes a JSON log line with the DAG, task, interval, try number, exception, and log URL. An alerting tool such as Slack or PagerDuty can take that payload once a webhook call is added.
5. **TaskFlow API.** The extract and load tasks use `@dag` and `@task`, and pass data through return values. No `xcom_push` or `xcom_pull` lookups by string.
6. **Config-driven DAG factory.** `dags/factories/source_factory.py` reads `include/sources.yaml` and registers one extract-and-load DAG per source. A new source takes about six lines of YAML and a dbt staging model, plus its Asset in the dbt DAG's schedule.

---

## The DAGs

### `dags/nyc_311_pipeline.py`: extract and load

|Task|Type|What it does|
|---|---|---|
|`freshness_sensor`|`PythonSensor`, reschedule mode|Passes when the dataset's latest `:updated_at` is newer than the interval start and at least `nyc_311_min_new_rows` rows (an Airflow Variable, default 1) have changed since then.|
|`extract_311`|`@task`|Pulls rows where `:updated_at` falls in `[data_interval_start, data_interval_end)`, 1,000 per page and up to 50 pages. It returns them through XCom.|
|`load_to_duckdb`|`@task`|Upserts into `raw_311.complaints` on `unique_key`, then emits `Asset("raw_311")`.|

### `dags/nyc_311_dbt.py`: transform

|Task|Type|What it does|
|---|---|---|
|`dbt_build`|`BashOperator`|Runs `dbt build --select source:<asset>+` for the Assets that triggered it, so only the models and tests that depend on them run. A manual run builds everything. It emits `Asset("mart_complaints_daily")`.|

The schedule is `raw_311 | raw_collisions | raw_noise`. The `|` means "any of these". A plain list would mean "all of these", so the DAG would wait for every source.

> **Why one dbt DAG and not one per source?** dbt already knows which models depend on which. One dbt DAG per source would copy that dependency graph into Airflow, and then two places have to agree.

### `dags/factories/source_factory.py`: the factory

|Function|What it does|
|---|---|
|`build_source_dag(cfg)`|Takes one entry from `sources.yaml` and returns a DAG with the same sensor, extract, and load steps. Its sensor uses a simpler rule: the source's latest timestamp is at or after the interval start.|
|`register_dags()`|Loops over the YAML and puts each DAG in the module's globals, which is where Airflow looks for DAGs.|

```yaml
sources:
  - name: nyc_noise_complaints
    socrata_id: erm2-nwe9
    primary_key: unique_key
    freshness_field: ":updated_at"
    asset_uri: raw_noise
    schedule: "@daily"
    where_filter: "complaint_type='Noise'"   # optional
  - name: nyc_collisions
    socrata_id: h9gi-nx95
    primary_key: collision_id
    freshness_field: crash_date
    asset_uri: raw_collisions
    schedule: "@daily"
    soft_fail: true   # optional: a sensor timeout is skipped, not failed
```

The factory lands every source in the same shape: key, freshness timestamp, load time, and the raw JSON. Typed columns are pulled out later in dbt staging, so the factory never needs to know a source's schema. The hand-written DAG lands typed columns instead.

### dbt models

|Model|Type|What it holds|
|---|---|---|
|`stg_311_complaints`|View|311 requests with renamed and typed columns.|
|`stg_noise_complaints`|View|The noise subset, read from the factory's raw JSON.|
|`stg_collisions`|View|Traffic crashes, read from the factory's raw JSON.|
|`mart_complaints_daily`|Incremental, `delete+insert`|One row per `complaint_date`, `borough`, and `complaint_type`, with complaint count, closed count, median and p95 resolution minutes, and the share of closed requests that closed late. Each run rebuilds every day that has newly loaded rows, so backfills and late updates reach it.|

---

## How to run it

You need Docker and the [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli).

```bash
# 1. Clone
git clone https://github.com/linsleymichira/airflow-dag-patterns.git
cd airflow-dag-patterns

# 2. Optional: add a free Socrata app token for a higher API rate limit
cp .env.example .env   # then fill in AIRFLOW_VAR_SOCRATA_APP_TOKEN

# 3. Start Airflow
astro dev start

# 4. Open http://localhost:8080 and unpause all four DAGs
```

Get a token [here](https://data.cityofnewyork.us/profile/edit/developer_settings). The DAGs run without one.

### Backfill a date range

```bash
astro dev run backfill create --dag-id nyc_311_pipeline \
  --from-date 2026-05-01 --to-date 2026-05-03
```

The dates run through the same DAG as the daily schedule. Add `--reprocess-behavior completed` to run dates that already succeeded. Airflow 3 removed the older `airflow dags backfill` command.

### Run the tests without Docker

```bash
export AIRFLOW_HOME=$PWD
pip install "apache-airflow==3.0.*" apache-airflow-providers-standard pytest
pip install -r requirements.txt
pytest tests/dags/ -v
```

The tests check that every DAG file imports, that both hand-written DAGs load, that the factory registers one DAG per YAML entry, and that every ingest DAG covers a real time range. GitHub Actions runs the same tests on every pull request and every push to `main`.

---

## Known limits

- **Crash data arrives in batches.** The city publishes it about monthly, so most daily runs of `nyc_collisions_pipeline` time out and are marked skipped. Backfill the dates once they are published.
- **One run loads at most 50,000 rows.** Past that, the extract logs a warning and drops the rest.
- **An empty load still emits its Asset**, so the dbt DAG can run with nothing new.
- **The `updated_at` columns stay empty.** Socrata only returns `:updated_at` when a query selects it, and the extracts don't.

---

## Design questions

**Why reschedule mode for the sensor?** A sensor in poke mode holds a worker slot the whole time it waits. In reschedule mode it holds one only while it checks. On a small worker pool, that decides whether other DAGs queue behind it.

**What makes a rerun safe?** Two things: the query is bounded by the run's own interval and not by "now", and the load upserts on the natural key. There is one catch. The city keeps updating old requests, and an updated request moves to a later `:updated_at`. A rerun of an old interval can therefore return fewer rows than the first run did. It still can't create duplicates.

**Why `CronDataIntervalTimetable` and not just `"@daily"`?** Airflow 3 changed what a bare cron string means. A run's interval now starts and ends at the same moment, so a bounded extract asks for an empty range, loads nothing, and still shows as successful. The timetable brings back day-long intervals, and a test checks for it.

**Has the backfill been tested?** Yes, against a stand-in for the city's API. On Airflow 3.2.1 with real DuckDB and dbt, `airflow backfill create` ran all three ingest DAGs for May 1 to 3, 2026. Every load and dbt run succeeded. A second pass of one day, with one older request changed in between, updated that request and added no duplicates.

**Why Assets and not `TriggerDagRunOperator` or `ExternalTaskSensor`?** `TriggerDagRunOperator` makes the upstream DAG name each DAG it starts. `ExternalTaskSensor` makes the downstream DAG poll for a specific run, which breaks when the two schedules don't line up. With Assets, neither DAG names the other, and any number of DAGs can listen to the same Asset.

**Why DuckDB?** It runs inside the Python process, so there is no database service to start. It is columnar, which suits the median and percentile work in the mart, and dbt supports it through `dbt-duckdb`.

**Why run dbt from Airflow with a `BashOperator`?** It is the smallest setup that works for a team already on Airflow. dbt Cloud adds managed state and CI at a price. Dagster fits dbt-heavy work well, but it would be a second orchestrator.

**How do you avoid alert fatigue?** Airflow calls `on_failure_callback` only once a task has run out of retries, and `alert_callback` checks the try number as a second guard. Grouping repeated alerts from one DAG is on the roadmap.

**How are secrets handled?** The code reads the API token with `Variable.get("socrata_app_token", default="")`, and `.env` is gitignored. In production, a [secrets backend](https://airflow.apache.org/docs/apache-airflow/stable/security/secrets/secrets-backend/index.html) can supply the same Variable with no change to the DAG code.

**When is a factory better than a hand-written DAG?** When many pipelines share the same shape and only their inputs differ. A DAG with unusual branching or custom logic is easier to read by hand. A good test: if a new source needs less YAML than the diff against an existing DAG, use the factory.

**What does a factory cost?** The file is parsed again and again (every 30 seconds by default), so a large YAML file slows DAG processing. Debugging is also harder, because no file is named after `nyc_collisions_pipeline`. Keeping one hand-written DAG in the same shape gives people something to compare against.

---

## Roadmap

- [ ] **Cross-source mart:** 311 complaints beside traffic crashes and noise, by day and borough ([spec](specs/001-cross-source-mart/spec.md))
- [ ] **Dynamic task mapping:** one extract task per complaint type, decided at run time
- [ ] **Sensor pool:** cap how many sensors poll at once, the way the `duckdb` pool does for writes
- [ ] **Alert grouping:** suppress repeats from the same DAG within a set window
- [ ] **Data checks before dbt:** stop the Asset from firing when a load breaks its contract
- [ ] **dbt in CI:** build the models against a temporary DuckDB file on every pull request

---

## License

MIT. See [`LICENSE`](LICENSE).

## Author

Linsley Michira, People Analytics & Automation Data Analyst @ JD North America (JDNA). I run production GCP pipelines (Airflow + dbt + BigQuery + Data Vault 2.0) for People + Finance teams across a 7-brand retail portfolio. The patterns here are the ones I use at work, shown on public data.

📧 linsleymichira@outlook.com
💼 [LinkedIn](https://linkedin.com/in/linsley-michira)
