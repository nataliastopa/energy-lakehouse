with price_vs_renewables as (
    select * from mart_price_vs_renewables
),

-- The "or ... is null" branch lets the filter's All selection return every row.
final as (
    select
        business_date,
        renewable_share,
        avg_energy_price_gross_pln_per_kwh
    from price_vs_renewables
    where
        business_date between :date_range.min and :date_range.max
        or :date_range is null
)

select * from final
