with shift_savings as (
    select * from mart_shift_savings
),

-- The "or ... is null" branches let the filters' All selection return every row.
filtered as (
    select
        appliance,
        savings_pln
    from shift_savings
    where
        (
            business_date between :date_range.min and :date_range.max
            or :date_range is null
        )
        and (array_contains(:appliance, appliance) or :appliance is null)
),

final as (
    select
        appliance,
        avg(savings_pln) as avg_savings_pln_per_cycle,
        -- An estimate that assumes one cycle per day, every day of the year (issue #76).
        avg(savings_pln) * 365 as estimated_yearly_savings_pln,
        count(*) as business_date_count
    from filtered
    group by appliance
)

select * from final
