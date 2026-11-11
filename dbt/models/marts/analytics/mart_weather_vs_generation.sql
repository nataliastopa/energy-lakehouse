{#
    Design choice, not from an IMGW source: about 2/3 of the 62-station synoptic network seen
    in the current-hour API (ADR 0021, F9), so a day averaged over fewer stations is flagged
    (ADR 0022).
#}
{% set full_coverage_min_stations = 40 %}

with grid_generation as (
    select * from {{ ref('fct_grid_generation') }}
),

weather_hourly as (
    select * from {{ ref('stg_imgw__weather_hourly') }}
),

-- IMGW reports per hour and PSE per 15 minutes, so generation is averaged to the hour; an hour
-- with fewer than four periods would describe part of the hour only (ADR 0022).
generation_hours as (
    select
        date_trunc('hour', period_start_utc) as hour_start_utc,
        avg(wind_generation_mw) as wind_generation_mw,
        avg(pv_generation_mw) as pv_generation_mw
    from grid_generation
    group by date_trunc('hour', period_start_utc)
    having count(*) = 4
),

-- avg ignores nulls, so each measure averages the stations that reported it.
weather_hours as (
    select
        observed_at_utc as hour_start_utc,
        avg(temperature_c) as temperature_c,
        avg(wind_speed_ms) as wind_speed_ms,
        avg(cloud_cover_oktas) as cloud_cover_oktas,
        count(*) as station_count
    from weather_hourly
    group by observed_at_utc
),

matched_hours as (
    select
        cast({{ to_warsaw_local('generation_hours.hour_start_utc') }} as date) as business_date,
        generation_hours.wind_generation_mw,
        generation_hours.pv_generation_mw,
        weather_hours.temperature_c,
        weather_hours.wind_speed_ms,
        weather_hours.cloud_cover_oktas,
        weather_hours.station_count
    from generation_hours
    inner join weather_hours
        on generation_hours.hour_start_utc = weather_hours.hour_start_utc
),

daily as (
    select
        business_date,
        cast(avg(wind_speed_ms) as decimal(8, 4)) as avg_wind_speed_ms,
        cast(avg(cloud_cover_oktas) as decimal(8, 4)) as avg_cloud_cover_oktas,
        cast(avg(temperature_c) as decimal(8, 4)) as avg_temperature_c,
        cast(avg(station_count) as decimal(8, 4)) as avg_station_count,
        cast(avg(wind_generation_mw) as decimal(12, 5)) as avg_wind_generation_mw,
        cast(avg(pv_generation_mw) as decimal(12, 5)) as avg_pv_generation_mw,
        count(*) as hour_count
    from matched_hours
    group by business_date
),

final as (
    select
        business_date,
        avg_wind_speed_ms,
        avg_cloud_cover_oktas,
        avg_temperature_c,
        avg_station_count,
        avg_station_count >= {{ full_coverage_min_stations }} as has_full_station_coverage,
        avg_wind_generation_mw,
        avg_pv_generation_mw,
        hour_count
    from daily
)

select * from final
