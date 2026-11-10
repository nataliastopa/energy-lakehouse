-- mart_price_vs_renewables joins the facts on period_start_utc and groups by the grid fact's
-- business_date, so a period both facts assign to different dates would land in the wrong day.
with energy_price as (
    select * from {{ ref('fct_energy_price') }}
),

grid_generation as (
    select * from {{ ref('fct_grid_generation') }}
),

final as (
    select
        energy_price.period_start_utc,
        energy_price.business_date as price_business_date,
        grid_generation.business_date as grid_business_date
    from energy_price
    inner join grid_generation
        on energy_price.period_start_utc = grid_generation.period_start_utc
    where energy_price.business_date != grid_generation.business_date
)

select * from final
