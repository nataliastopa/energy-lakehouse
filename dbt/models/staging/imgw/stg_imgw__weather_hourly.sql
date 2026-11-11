with source as (
    select * from {{ source('imgw', 'weather_hourly') }}
),

final as (
    select
        cast(station_id as string) as station_id,
        cast(source_station_code as string) as source_station_code,
        cast(station_name as string) as station_name,
        cast(observed_at_utc as timestamp) as observed_at_utc,
        cast(temperature_c as decimal(4, 1)) as temperature_c,
        cast(wind_speed_ms as decimal(4, 1)) as wind_speed_ms,
        cast(cloud_cover_oktas as int) as cloud_cover_oktas,
        cast(is_sky_obscured as boolean) as is_sky_obscured,
        -- Silver's column name (ADR 0021), kept so staging stays 1:1 with the source.
        cast(source as string) as source,  -- noqa: RF04
        cast(source_run_id as string) as source_run_id,
        cast(bronze_ingested_at_utc as timestamp) as bronze_ingested_at_utc
    from source
)

select * from final
