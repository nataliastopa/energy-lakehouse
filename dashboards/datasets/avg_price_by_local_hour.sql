with energy_price as (
    select * from fct_energy_price
),

-- The "or ... is null" branch lets the filter's All selection return every row.
filtered as (
    select
        period_start_local,
        energy_price_gross_pln_per_kwh
    from energy_price
    where
        business_date between :date_range.min and :date_range.max
        or :date_range is null
),

-- Local hours, so hour 2 is missing on the 23-hour day and has eight periods on the 25-hour day.
final as (
    select
        hour(period_start_local) as local_hour,
        avg(energy_price_gross_pln_per_kwh) as avg_energy_price_gross_pln_per_kwh
    from filtered
    group by hour(period_start_local)
)

select * from final
