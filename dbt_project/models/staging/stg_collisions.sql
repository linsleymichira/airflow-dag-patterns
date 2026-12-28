{{ config(materialized='view') }}

-- Factory-landed crashes sit in raw_collisions.records with a generic (id, freshness_at, raw)
-- shape. Pull the typed fields out of the JSON payload here. Add columns as the mart needs them.
select
    collision_id,
    freshness_at as crash_at,
    nullif(trim(raw ->> 'borough'), '') as borough,
    try_cast(raw ->> 'number_of_persons_injured' as integer) as persons_injured,
    try_cast(raw ->> 'number_of_persons_killed' as integer) as persons_killed,
    cast(freshness_at as date) as crash_date,
    _loaded_at
from {{ source('raw_collisions', 'records') }}
