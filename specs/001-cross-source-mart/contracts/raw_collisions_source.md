# Contract: traffic-crash source landing

The factory-produced landing that the mart depends on. Fixes the config surface, the landed
table shape, and the emitted Asset.

## Factory config (`include/sources.yaml`)

Replaces the `nyc_taxi` entry.

```yaml
- name: nyc_collisions
  socrata_id: h9gi-nx95
  primary_key: collision_id
  freshness_field: ":updated_at"
  asset_uri: raw_collisions
  schedule: "@daily"
  soft_fail: true
  stall_after_days: 45
```

Contract points:

- `primary_key: collision_id` MUST be a real, unique column on the dataset (verified: unique
  across all 2,269,187 rows). The factory loader raises if no row carries this key.
- `freshness_field: ":updated_at"` drives both the reschedule-mode sensor and the extract
  `$where` bounds. [Updated: 2026-07-29] Previously `crash_date`, on the reasoning that
  extraction should be event-date aligned with the mart grain. Changed after review: `max(crash_date)`
  stops advancing once NYC finishes publishing a batch, so an event-date sensor goes blind to a
  crash revised months later, and an event-date extract window could only reach that record via a
  manual rerun of a historical interval. Verified live on 2026-07-29: `max(:updated_at)` is
  2026-06-15 against a `max(crash_date)` of 2026-06-11.
- **The mart's event-date grain does not depend on this.** `stg_collisions` reads `crash_date`
  out of the JSON payload rather than from the landed `freshness_at`, so a June crash published
  in August still aggregates onto its June key. Deriving the event date from `freshness_at`
  would stamp it with the publication date and silently corrupt the grain.
- `soft_fail: true` with `stall_after_days: 45`. Crashes publish in roughly monthly batches, so a
  current interval legitimately has nothing and the 6-hour sensor timeout must SKIP rather than
  fail. Because a skip hides a permanent outage, the sensor emits a structured
  `source_publication_stall` log line once the publication gap exceeds 45 days. Neither key is
  set on the continuously-published sources, where a timeout is a genuine stall that must page.

## Landed table: `raw_collisions.records`

|Column|Type|Contract|
|---|---|---|
|`collision_id`|VARCHAR (PK)|Natural key, `INSERT OR REPLACE` upsert target|
|`freshness_at`|TIMESTAMP|Publication timestamp (`:updated_at`). [Updated: 2026-07-29] Previously the event timestamp (`crash_date`). The event date now comes from the JSON payload in staging|
|`raw`|JSON|Full Socrata payload|
|`_loaded_at`|TIMESTAMP|Load timestamp|

## Emitted Asset

- Produces `Asset("raw_collisions")` on successful load.
- Consumer `nyc_311_dbt` subscribes via `schedule=(RAW_311 | RAW_COLLISIONS | RAW_NOISE)` (OR).

## Behavior guarantees

- **Idempotent (Constitution I)**: same interval re-pull produces the same rows via
  `INSERT OR REPLACE` on `collision_id`. A revised record (same `collision_id`, same stable
  `crash_date`) overwrites the prior version.
- **Freshness (Constitution II)**: the sensor fires only when `max(:updated_at) > data_interval_start`.
  On bleeding-edge intervals it reschedules and times out until NYC publishes the next batch, then
  SKIPS rather than fails because `soft_fail` is set. Note the sensor field change does not make
  current intervals pass: as of 2026-07-29 `max(:updated_at)` is 2026-06-15, still well behind a
  current interval start, so the expected steady state today is a skipped collisions sensor.
- **Alerting (Constitution IV)**: inherits `on_failure_callback=alert_callback` from the factory.

## Retired by this change

The `nyc_taxi` source, its `raw_taxi` dbt source, and `stg_taxi_trips` are removed. The taxi
entry was a dead 2014 snapshot with a non-existent `freshness_field` and `primary_key`, so the
replacement also retires that pre-existing defect.
