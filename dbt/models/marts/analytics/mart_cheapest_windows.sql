with energy_price as (
    select * from {{ ref('fct_energy_price') }}
),

appliances as (
    select * from {{ ref('appliances') }}
),

appliance_cycles as (
    select
        appliance,
        energy_kwh_per_cycle,
        cast(ceil(cycle_minutes / 15) as int) as cycle_periods
    from appliances
),

-- Silver keeps only complete business dates (ADR 0014), so consecutive indexes within a date
-- are consecutive UTC periods, also on 23- and 25-hour days.
indexed_periods as (
    select
        business_date,
        period_start_utc,
        period_end_utc,
        energy_price_gross_pln_per_kwh,
        row_number() over (
            partition by business_date order by period_start_utc
        ) as period_index,
        sum(energy_price_gross_pln_per_kwh) over (
            partition by business_date
            order by period_start_utc
            rows between unbounded preceding and current row
        ) as cumulative_price_pln_per_kwh
    from energy_price
),

-- A window ends at the period cycle_periods - 1 after its start within the same business date, so
-- a window that would run past the end of the date has no end row and is never formed.
candidate_windows as (
    select
        window_start.business_date,
        appliance_cycles.appliance,
        appliance_cycles.cycle_periods,
        appliance_cycles.energy_kwh_per_cycle,
        window_start.period_start_utc as window_start_utc,
        window_end.period_end_utc as window_end_utc,
        window_end.cumulative_price_pln_per_kwh
        - window_start.cumulative_price_pln_per_kwh
        + window_start.energy_price_gross_pln_per_kwh as window_price_sum_pln_per_kwh
    from indexed_periods as window_start
    cross join appliance_cycles
    inner join indexed_periods as window_end
        on
            window_start.business_date = window_end.business_date
            and window_start.period_index + appliance_cycles.cycle_periods - 1
            = window_end.period_index
),

ranked_windows as (
    select
        *,
        row_number() over (
            partition by business_date, appliance
            order by window_price_sum_pln_per_kwh asc, window_start_utc asc
        ) as cost_rank
    from candidate_windows
),

final as (
    select
        business_date,
        appliance,
        cycle_periods,
        window_start_utc,
        window_end_utc,
        -- Same expression as in mart_shift_savings, so the default window can never be cheaper.
        cast(
            energy_kwh_per_cycle * window_price_sum_pln_per_kwh / cycle_periods
            as decimal(18, 6)
        ) as energy_cost_pln,
        -- Session-independent conversion, as in fct_energy_price (ADR 0016).
        convert_timezone(
            'UTC',
            'Europe/Warsaw',
            timestamp_ntz '1970-01-01 00:00:00'
            + make_dt_interval(0, 0, 0, unix_seconds(window_start_utc))
        ) as window_start_local,
        convert_timezone(
            'UTC',
            'Europe/Warsaw',
            timestamp_ntz '1970-01-01 00:00:00'
            + make_dt_interval(0, 0, 0, unix_seconds(window_end_utc))
        ) as window_end_local
    from ranked_windows
    where cost_rank = 1
)

select * from final
