with shift_savings as (
    select * from mart_shift_savings
),

final as (
    select distinct appliance
    from shift_savings
)

select * from final
