with energy_price as (
    select * from {{ ref('stg_pse__energy_price') }}
),

tariffs as (
    select * from {{ ref('tariffs') }}
),

priced as (
    select
        energy_price.period_start_utc,
        energy_price.period_end_utc,
        energy_price.business_date,
        energy_price.price_pln_per_mwh,
        vat.value as vat_rate,
        excise.value as excise_pln_per_mwh
    from energy_price
    inner join tariffs as vat
        on
            vat.component = 'vat_rate'
            and energy_price.business_date >= vat.valid_from
            and (vat.valid_to is null or energy_price.business_date <= vat.valid_to)
    inner join tariffs as excise
        on
            excise.component = 'excise_pln_per_mwh'
            and energy_price.business_date >= excise.valid_from
            and (excise.valid_to is null or energy_price.business_date <= excise.valid_to)
),

final as (
    select
        period_start_utc,
        period_end_utc,
        business_date,
        price_pln_per_mwh,
        vat_rate,
        excise_pln_per_mwh,
        cast(
            (price_pln_per_mwh + excise_pln_per_mwh) / 1000 * (1 + vat_rate) as decimal(20, 10)
        ) as energy_price_gross_pln_per_kwh,
        -- A cast from timestamp to timestamp_ntz reads the session time zone; epoch seconds and
        -- timestamp_ntz arithmetic do not (ADR 0016).
        convert_timezone(
            'UTC',
            'Europe/Warsaw',
            timestamp_ntz '1970-01-01 00:00:00'
            + make_dt_interval(0, 0, 0, unix_seconds(period_start_utc))
        ) as period_start_local
    from priced
)

select * from final
