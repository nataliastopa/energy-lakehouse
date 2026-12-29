-- has_full_hour_coverage compares weather hours with PSE periods. This checks it against the
-- calendar instead, so a day whose generation is incomplete cannot pass as full: the length of the
-- Europe/Warsaw day is 23, 24 or 25 hours (ADR 0022).
with weather_vs_generation as (
    select * from {{ ref('mart_weather_vs_generation') }}
),

final as (
    select
        business_date,
        hour_count,
        has_full_hour_coverage,
        cast((
            unix_timestamp(make_timestamp(
                year(date_add(business_date, 1)),
                month(date_add(business_date, 1)),
                day(date_add(business_date, 1)),
                0, 0, 0, 'Europe/Warsaw'
            ))
            - unix_timestamp(make_timestamp(
                year(business_date), month(business_date), day(business_date),
                0, 0, 0, 'Europe/Warsaw'
            ))
        ) / 3600 as int) as calendar_hours
    from weather_vs_generation
)

select *
from final
where has_full_hour_coverage != (hour_count = calendar_hours)
