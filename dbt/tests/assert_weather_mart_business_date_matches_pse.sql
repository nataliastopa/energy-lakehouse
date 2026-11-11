-- mart_weather_vs_generation dates each hour by the Europe/Warsaw date of its start, not by the
-- PSE business_date, so a period of a used hour whose business_date differs would put
-- generation into another day than PSE does (ADR 0022).
with grid_generation as (
    select * from {{ ref('fct_grid_generation') }}
),

weather_hourly as (
    select * from {{ ref('stg_imgw__weather_hourly') }}
),

complete_hours as (
    select date_trunc('hour', period_start_utc) as hour_start_utc
    from grid_generation
    group by date_trunc('hour', period_start_utc)
    having count(*) = 4
),

used_hours as (
    select complete_hours.hour_start_utc
    from complete_hours
    where complete_hours.hour_start_utc in (
        select weather_hourly.observed_at_utc from weather_hourly
    )
),

final as (
    select
        used_hours.hour_start_utc,
        grid_generation.period_start_utc,
        grid_generation.business_date as pse_business_date,
        cast({{ to_warsaw_local('used_hours.hour_start_utc') }} as date) as mart_business_date
    from used_hours
    inner join grid_generation
        on used_hours.hour_start_utc = date_trunc('hour', grid_generation.period_start_utc)
)

select * from final
where pse_business_date != mart_business_date
