-- Every business date follows the previous one in the same mart. The other tests see only dates
-- that exist, so a date missing from one or both sources would pass them. Each mart is compared
-- with itself: prices end two days after generation, and the current date plays no part. The
-- tested marts have no downstream models, so a gap fails the build without blocking the refresh.
with shift_savings as (
    select * from {{ ref('mart_shift_savings') }}
),

price_vs_renewables as (
    select * from {{ ref('mart_price_vs_renewables') }}
),

business_dates as (
    select distinct
        'mart_shift_savings' as mart,
        business_date
    from shift_savings
    union all
    select distinct
        'mart_price_vs_renewables' as mart,
        business_date
    from price_vs_renewables
),

final as (
    select
        mart,
        business_date,
        lag(business_date) over (
            partition by mart
            order by business_date
        ) as previous_business_date
    from business_dates
)

select *
from final
where datediff(business_date, previous_business_date) > 1
