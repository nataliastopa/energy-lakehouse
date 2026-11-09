with source as (
    select * from {{ source('pse', 'energy_price') }}
),

final as (
    select
        cast(period_start_utc as timestamp) as period_start_utc,
        cast(period_end_utc as timestamp) as period_end_utc,
        cast(business_date as date) as business_date,
        cast(price_pln_per_mwh as decimal(12, 5)) as price_pln_per_mwh,
        cast(publication_ts_utc as timestamp) as publication_ts_utc,
        cast(source_run_id as string) as source_run_id,
        cast(bronze_ingested_at_utc as timestamp) as bronze_ingested_at_utc
    from source
)

select * from final
