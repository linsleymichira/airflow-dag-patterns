{{ config(materialized='view') }}

-- Factory-landed motor vehicle collisions land in raw_collisions.records with the generic
-- (id, freshness_at, raw) shape. Pull the typed fields out of the JSON payload here.
--
-- Severity note: `number_of_persons_injured` / `number_of_persons_killed` are nullable in the
-- source and a NULL means UNREPORTED, not zero (NYC writes an explicit 0 when it means zero,
-- and finalizes fatality determinations later). Do not coalesce them to 0 downstream.
-- crash_at / crash_date come from the JSON payload, NOT from freshness_at. freshness_at carries
-- the source's PUBLICATION timestamp (:updated_at), because the extract windows on publication
-- so late-arriving and revised records land in the run that publishes them. Deriving the event
-- date from freshness_at would therefore stamp a June crash with its August publication date and
-- silently corrupt the mart's grain.
select
    collision_id,
    try_cast(raw ->> 'crash_date' as timestamp) as crash_at,
    nullif(trim(raw ->> 'borough'), '') as borough,
    try_cast(raw ->> 'number_of_persons_injured' as integer) as persons_injured,
    try_cast(raw ->> 'number_of_persons_killed' as integer) as persons_killed,
    cast(try_cast(raw ->> 'crash_date' as timestamp) as date) as crash_date,
    _loaded_at
from {{ source('raw_collisions', 'records') }}
