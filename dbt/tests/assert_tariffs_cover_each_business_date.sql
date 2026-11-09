-- Each business date in staging matches exactly one row of every tariff component; a gap would
-- drop the date from fct_energy_price and an overlap would duplicate its periods.
with energy_price as (
    select * from {{ ref('stg_pse__energy_price') }}
),

tariffs as (
    select * from {{ ref('tariffs') }}
),

business_dates as (
    select distinct business_date
    from energy_price
),

components as (
    select distinct component
    from tariffs
),

matches as (
    select
        business_dates.business_date,
        components.component,
        count(tariffs.component) as matching_rows
    from business_dates
    cross join components
    left join tariffs
        on
            components.component = tariffs.component
            and business_dates.business_date >= tariffs.valid_from
            and (tariffs.valid_to is null or business_dates.business_date <= tariffs.valid_to)
    group by business_dates.business_date, components.component
)

select *
from matches
where matching_rows != 1
