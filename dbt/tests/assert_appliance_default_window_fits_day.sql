-- The default cycle must start at or after 03:00 and end by midnight local time: before 03:00
-- the wall-clock time can fall in the hour skipped or repeated on DST days, and a cycle past
-- midnight would leave its business date, so it would not be comparable with the cheapest window.
with appliances as (
    select * from {{ ref('appliances') }}
),

minutes as (
    select
        appliance,
        default_start_local,
        cycle_minutes,
        cast(substr(default_start_local, 1, 2) as int) * 60
        + cast(substr(default_start_local, 4, 2) as int) as start_minute,
        cast(ceil(cycle_minutes / 15) as int) * 15 as window_minutes
    from appliances
)

select *
from minutes
where
    start_minute < 180
    or start_minute + window_minutes > 1440
