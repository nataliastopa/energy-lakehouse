with energy_price as (
    select * from fct_energy_price
),

grid_generation as (
    select * from fct_grid_generation
),

-- Inner join, so the price and the generation averages describe the same periods (ADR 0019).
-- The "or ... is null" branch lets the filter's All selection return every row.
filtered as (
    select
        energy_price.period_start_local,
        energy_price.energy_price_gross_pln_per_kwh,
        grid_generation.pv_generation_mw,
        grid_generation.wind_generation_mw
    from energy_price
    inner join grid_generation
        on energy_price.period_start_utc = grid_generation.period_start_utc
    where
        energy_price.business_date between :date_range.min and :date_range.max
        or :date_range is null
),

-- Local hours, so hour 2 is missing on the 23-hour day and has eight periods on the 25-hour day.
final as (
    select
        hour(period_start_local) as local_hour,
        avg(pv_generation_mw) as avg_pv_generation_mw,
        avg(wind_generation_mw) as avg_wind_generation_mw,
        avg(energy_price_gross_pln_per_kwh) as avg_energy_price_gross_pln_per_kwh
    from filtered
    group by hour(period_start_local)
)

select * from final
