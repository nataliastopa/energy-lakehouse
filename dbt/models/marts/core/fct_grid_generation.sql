with grid_generation as (
    select * from {{ ref('stg_pse__grid_generation') }}
),

final as (
    select
        period_start_utc,
        period_end_utc,
        business_date,
        pv_generation_mw,
        wind_generation_mw,
        demand_mw,
        {{ to_warsaw_local('period_start_utc') }} as period_start_local
    from grid_generation
)

select * from final
