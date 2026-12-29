with weather_vs_generation as (
    select * from mart_weather_vs_generation
),

-- Days averaged over fewer stations or without weather for every hour are left out (ADR 0022).
-- The "or ... is null" branch lets the filter's All selection return every row.
final as (
    select
        business_date,
        avg_wind_speed_ms,
        avg_wind_generation_mw
    from weather_vs_generation
    where
        has_full_station_coverage
        and has_full_hour_coverage
        and (
            business_date between :date_range.min and :date_range.max
            or :date_range is null
        )
)

select * from final
