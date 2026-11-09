with energy_price as (
    select * from fct_energy_price
),

-- The "or ... is null" branch lets the filter's All selection return every row.
filtered as (
    select
        business_date,
        energy_price_gross_pln_per_kwh
    from energy_price
    where
        business_date between :date_range.min and :date_range.max
        or :date_range is null
),

final as (
    select
        business_date,
        min(energy_price_gross_pln_per_kwh) as min_energy_price_gross_pln_per_kwh,
        avg(energy_price_gross_pln_per_kwh) as avg_energy_price_gross_pln_per_kwh,
        max(energy_price_gross_pln_per_kwh) as max_energy_price_gross_pln_per_kwh
    from filtered
    group by business_date
)

select * from final
