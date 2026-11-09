with energy_price as (
    select * from {{ ref('fct_energy_price') }}
),

appliances as (
    select * from {{ ref('appliances') }}
),

cheapest_windows as (
    select * from {{ ref('mart_cheapest_windows') }}
),

business_dates as (
    select distinct business_date
    from energy_price
),

-- timestamp_ntz arithmetic ignores the session time zone (ADR 0016).
default_starts as (
    select
        business_dates.business_date,
        appliances.appliance,
        appliances.energy_kwh_per_cycle,
        cast(ceil(appliances.cycle_minutes / 15) as int) as cycle_periods,
        cast(business_dates.business_date as timestamp_ntz)
        + make_dt_interval(
            0,
            cast(substr(appliances.default_start_local, 1, 2) as int),
            cast(substr(appliances.default_start_local, 4, 2) as int)
        ) as default_start_local
    from business_dates
    cross join appliances
),

-- Default starts are at or after 03:00 (assert_appliance_default_window_fits_day), so the local
-- time matches exactly one period; a start that matches none is dropped and fails the
-- equal_rowcount test against mart_cheapest_windows.
default_windows as (
    select
        default_starts.business_date,
        default_starts.appliance,
        default_starts.energy_kwh_per_cycle,
        default_starts.cycle_periods,
        default_starts.default_start_local,
        energy_price.period_start_utc as default_start_utc
    from default_starts
    inner join energy_price
        on
            default_starts.business_date = energy_price.business_date
            and default_starts.default_start_local = energy_price.period_start_local
),

-- A default window with fewer periods than the cycle is dropped here; the equal_rowcount test
-- against mart_cheapest_windows then fails instead of reporting a partial cost.
default_costs as (
    select
        default_windows.business_date,
        default_windows.appliance,
        default_windows.default_start_utc,
        default_windows.default_start_local,
        cast(
            default_windows.energy_kwh_per_cycle
            * sum(energy_price.energy_price_gross_pln_per_kwh)
            / default_windows.cycle_periods
            as decimal(18, 6)
        ) as default_energy_cost_pln
    from default_windows
    inner join energy_price
        on
            default_windows.business_date = energy_price.business_date
            and default_windows.default_start_utc <= energy_price.period_start_utc
            and energy_price.period_start_utc < timestampadd(
                minute, default_windows.cycle_periods * 15, default_windows.default_start_utc
            )
    group by
        default_windows.business_date,
        default_windows.appliance,
        default_windows.default_start_utc,
        default_windows.default_start_local,
        default_windows.energy_kwh_per_cycle,
        default_windows.cycle_periods
    having count(*) = default_windows.cycle_periods
),

final as (
    select
        default_costs.business_date,
        default_costs.appliance,
        default_costs.default_start_utc,
        default_costs.default_start_local,
        default_costs.default_energy_cost_pln,
        cheapest_windows.window_start_utc as cheapest_start_utc,
        cheapest_windows.window_start_local as cheapest_start_local,
        cheapest_windows.energy_cost_pln as cheapest_energy_cost_pln,
        default_costs.default_energy_cost_pln
        - cheapest_windows.energy_cost_pln as savings_pln
    from default_costs
    inner join cheapest_windows
        on
            default_costs.business_date = cheapest_windows.business_date
            and default_costs.appliance = cheapest_windows.appliance
)

select * from final
