with source as (
    select * from {{ source('pse', 'grid_generation') }}
),

final as (
    select
        cast(period_start_utc as timestamp) as period_start_utc,
        cast(period_end_utc as timestamp) as period_end_utc,
        cast(business_date as date) as business_date,
        cast(pv_generation_mw as decimal(12, 5)) as pv_generation_mw,
        cast(wind_generation_mw as decimal(12, 5)) as wind_generation_mw,
        cast(demand_mw as decimal(12, 5)) as demand_mw,
        cast(publication_ts_utc as timestamp) as publication_ts_utc,
        cast(source_run_id as string) as source_run_id,
        cast(bronze_ingested_at_utc as timestamp) as bronze_ingested_at_utc
    from source
)

select * from final
