with energy_price as (
    select * from {{ ref('fct_energy_price') }}
),

grid_generation as (
    select * from {{ ref('fct_grid_generation') }}
),

-- Only periods with both a price and grid values count, so the price and the share of a day
-- describe the same periods.
matched_periods as (
    select
        grid_generation.business_date,
        energy_price.energy_price_gross_pln_per_kwh,
        grid_generation.pv_generation_mw,
        grid_generation.wind_generation_mw,
        grid_generation.demand_mw
    from energy_price
    inner join grid_generation
        on energy_price.period_start_utc = grid_generation.period_start_utc
),

-- Every period lasts 15 minutes, so a sum of average MW is proportional to the day's energy and
-- the ratio of sums is the energy-weighted share (ADR 0019).
final as (
    select
        business_date,
        cast(
            avg(energy_price_gross_pln_per_kwh) as decimal(20, 10)
        ) as avg_energy_price_gross_pln_per_kwh,
        cast(
            sum(pv_generation_mw + wind_generation_mw) / sum(demand_mw) as decimal(10, 6)
        ) as renewable_share,
        cast(avg(pv_generation_mw) as decimal(12, 5)) as avg_pv_generation_mw,
        cast(avg(wind_generation_mw) as decimal(12, 5)) as avg_wind_generation_mw,
        cast(avg(demand_mw) as decimal(12, 5)) as avg_demand_mw,
        count(*) as period_count
    from matched_periods
    group by business_date
)

select * from final
