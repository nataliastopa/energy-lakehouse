-- A cheapest window starts at or after the business date's Europe/Warsaw midnight, ends at or
-- before the next one, and spans exactly its cycle's periods.
with cheapest_windows as (
    select * from {{ ref('mart_cheapest_windows') }}
),

bounded as (
    select
        business_date,
        appliance,
        cycle_periods,
        window_start_utc,
        window_end_utc,
        make_timestamp(
            year(business_date), month(business_date), day(business_date),
            0, 0, 0, 'Europe/Warsaw'
        ) as day_start_utc,
        make_timestamp(
            year(date_add(business_date, 1)),
            month(date_add(business_date, 1)),
            day(date_add(business_date, 1)),
            0, 0, 0, 'Europe/Warsaw'
        ) as day_end_utc
    from cheapest_windows
)

select *
from bounded
where
    window_start_utc < day_start_utc
    or window_end_utc > day_end_utc
    or timestampdiff(minute, window_start_utc, window_end_utc) != cycle_periods * 15
