with cheapest_windows as (
    select * from mart_cheapest_windows
),

-- The "or ... is null" branches let the filters' All selection return every row.
filtered as (
    select
        appliance,
        window_start_local
    from cheapest_windows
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
        hour(window_start_local) as start_local_hour,
        count(*) as window_start_count
    from filtered
    group by appliance, hour(window_start_local)
)

select * from final
