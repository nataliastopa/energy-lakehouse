# 0019. Gold: grid generation and price vs renewables

## Status

Accepted (amended 2026-11-10)

## Date

2026-11-10

## Context

Issue #84. Silver `{env}_silver.grid_generation` holds PV and wind generation and demand per
15-minute period (ADR 0018). Gold needs the same data per period, and a daily view of how the
energy price relates to the share of PV and wind in demand. The dashboard is not changed here.

### Facts

- F1. PSE labels `demand` only "ZKSE power demand", `pv` "Total generation of photovoltaic
  sources" and `wi` "Total generation of Wind Sources"; no formal documentation or unit was found
  (ADR 0018, F1 and F2). No source seen says whether `demand` includes exports, storage charging
  or pumping, or whether `pv` and `wi` cover the same scope as `demand`.
- F2. The four real `his-wlk-cal` fixtures (`tests/fixtures/pse/`, 92 to 100 periods each) give,
  as `sum(pv + wi) / sum(demand)` per day: 0.283 (2026-03-29), 0.400 (2026-04-05),
  0.182 (2026-10-15) and 0.478 (2026-10-25). The largest single 15-minute ratio is 0.815, on
  2026-04-05. Computed locally from the fixture files on 2026-11-10.
- F3. Both silver tables keep only complete business dates (ADR 0014, ADR 0018), so a date
  present in both has 92, 96 or 100 periods in each.
- F4. Before this change the session-independent `_local` expression of ADR 0016 (Decision 3)
  was written out three times: once in `fct_energy_price` and twice in `mart_cheapest_windows`.
  The new fact would add a fourth copy.

### Options considered

Daily renewable share:

1. **Energy-weighted, `sum(pv + wind) / sum(demand)` over the day's periods** (chosen).
   - Each value is average power over 15 minutes, so a sum over the day is proportional to the
     day's energy, and the ratio is the share of the day's demand energy met by PV and wind.
   - A period with high demand weighs more than a night period with low demand, which matches
     how the energy was actually used.
2. **Average of the 15-minute shares.**
   - Gives a low-demand night period the same weight as the evening peak, so it answers "what was
     the share in a typical quarter-hour", not "how much of the day's energy was renewable". On
     the four fixture days (F2) the two differ by at most 0.0035.

## Decision

### 1. Models

- `staging/pse/stg_pse__grid_generation` (view): source `pse.grid_generation` in
  `{env}_silver`, the nine silver columns of ADR 0018 with explicit casts, rename and cast only,
  as in `stg_pse__energy_price`.
- `marts/core/fct_grid_generation` (table): one row per period with `period_start_utc`,
  `period_end_utc`, `business_date`, `pv_generation_mw`, `wind_generation_mw`, `demand_mw` and
  `period_start_local`.
- `marts/analytics/mart_price_vs_renewables` (table): the two facts are inner-joined on
  `period_start_utc` first, then grouped by the grid fact's `business_date`. One row per
  business date present in both, with `avg_energy_price_gross_pln_per_kwh`, `renewable_share`
  (option 1), `avg_pv_generation_mw`, `avg_wind_generation_mw`, `avg_demand_mw` and
  `period_count`. A period with a price but no grid values, or the reverse, does not count, so
  the price and the share describe the same periods.
- Output types: the averages keep the scale of their inputs (`decimal(20, 10)` for the price,
  `decimal(12, 5)` for MW); `renewable_share` is `decimal(10, 6)`, a design choice, not from a
  source: values are expected in 0 to 1.5, and 6 decimals is ample.

### 2. Macro

`dbt/macros/to_warsaw_local.sql` holds the ADR 0016 expression unchanged, and all four `_local`
columns use it (F4). The compiled SQL of `fct_energy_price` and `mart_cheapest_windows` was
compared before and after with `sqlfluff render`: identical once comments and whitespace are
removed. `.sqlfluff` gets `load_macros_from_path = dbt/macros`, because the jinja templater does
not know project macros otherwise.

### 3. Tests

- `unique` and `not_null` on `period_start_utc` in staging and the fact and on `business_date`
  in the mart; `not_null` on the measures.
- `equal_rowcount` and `relationships` from `fct_grid_generation` to staging; `relationships`
  from the mart's `business_date` to both facts.
- `period_count` in (92, 96, 100): a partial overlap between the facts fails (F3).
- Singular test `assert_price_and_grid_business_dates_match` (error): no period may have one
  `business_date` in `fct_energy_price` and another in `fct_grid_generation`, because the mart
  groups by the grid fact's date.
- `renewable_share` between 0 and 1.5 with **warn** severity. A value above 1 is possible in
  principle if PV and wind exceed domestic demand, for example while exporting or charging
  storage, but no source defines what `demand` contains (F1). The observed range is well below 1
  (F2), so the test flags outliers for review without failing the build on an unsourced bound.
- A dbt unit test on the mart: two periods with shares 1 and 1/3 give 0.5, not 0.667; a grid
  period without a price is not counted; a date with a price but no grid values has no row.

## Consequences

- The share rests on the PSE labels only (F1); if `demand` turns out to exclude something that
  `pv` or `wi` include, shares can be overstated. The warn-severity test is the only guard.
- Nothing here was run on the warehouse: the unit test, the data tests and the `_local` output of
  the macro are first checked by the next `gold-dev` run.
- The unit test runs on every `dbt build`, as in ADR 0016.
- The dashboard does not use the new mart yet; adding it is a separate change (ADR 0017 rules).

## Amendments

### 2026-11-10: first dev run

- A1. `gold-dev` on `feat/84-gold-grid-generation` ended TERMINATED SUCCESS (2026-11-10 08:51
  Europe/Warsaw): all models, data tests and unit tests passed on the warehouse, including
  `assert_price_and_grid_business_dates_match`.
- A2. `mart_price_vs_renewables` has 878 business dates, 2024-06-14..2026-11-08.
  `renewable_share` ranges from 0.011 to 0.591, inside the warn-severity bound of 0 to 1.5 and
  below 1 on every date. `corr(avg_energy_price_gross_pln_per_kwh, renewable_share)` is -0.586.
- A3. The macro refactor (Decision 2) did not change outputs: `mart_shift_savings` averages of
  `savings_pln` over 880 business dates per appliance are dishwasher 0.4133, tumble dryer
  0.4486 and washing machine 0.2303 PLN, identical to ADR 0016, A3.
