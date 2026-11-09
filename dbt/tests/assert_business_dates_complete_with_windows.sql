-- Every business date has the periods of its Europe/Warsaw day (92, 96 or 100) and one cheapest
-- window and one shift saving per appliance, so 23- and 25-hour days are neither dropped nor
-- truncated.
with energy_price as (
    select * from {{ ref('fct_energy_price') }}
),

appliances as (
    select * from {{ ref('appliances') }}
),

cheapest_windows as (
    select * from {{ ref('mart_cheapest_windows') }}
),

shift_savings as (
    select * from {{ ref('mart_shift_savings') }}
),

found_periods as (
    select
        business_date,
        count(*) as found_periods
    from energy_price
    group by business_date
),

expected_periods as (
    select
        business_date,
        found_periods,
        cast((
            unix_timestamp(make_timestamp(
                year(date_add(business_date, 1)),
                month(date_add(business_date, 1)),
                day(date_add(business_date, 1)),
                0, 0, 0, 'Europe/Warsaw'
            ))
            - unix_timestamp(make_timestamp(
                year(business_date), month(business_date), day(business_date),
                0, 0, 0, 'Europe/Warsaw'
            ))
        ) / 900 as int) as expected_periods
    from found_periods
),

window_counts as (
    select
        business_date,
        count(*) as windows
    from cheapest_windows
    group by business_date
),

saving_counts as (
    select
        business_date,
        count(*) as savings
    from shift_savings
    group by business_date
),

final as (
    select
        expected_periods.business_date,
        expected_periods.found_periods,
        expected_periods.expected_periods,
        coalesce(window_counts.windows, 0) as windows,
        coalesce(saving_counts.savings, 0) as savings,
        (select count(*) from appliances) as appliance_count
    from expected_periods
    left join window_counts
        on expected_periods.business_date = window_counts.business_date
    left join saving_counts
        on expected_periods.business_date = saving_counts.business_date
)

select *
from final
where
    found_periods != expected_periods
    or expected_periods not in (92, 96, 100)
    or windows != appliance_count
    or savings != appliance_count
