# 0016. Gold: household energy cost and cheapest windows

## Status

Accepted (amended 2026-11-09)

## Date

2026-11-09

## Context

Issue #72. The business question is when electricity is cheapest and how much a household saves
by shifting an appliance cycle. Gold has the RCE price per 15-minute period in PLN/MWh, excluding
taxes (ADR 0014, ADR 0015). Turning it into a household cost needs reference data
(invariant 6: only in `dbt/seeds/`), and every value needs a source (standards, Data).

### Facts

Checked on 2026-11-09.

- F1. Enea, consumer information on its dynamic-price offer: a dynamic-price contract is one
  "odzwierciedlająca wahania cen na rynkach energii elektrycznej, w szczególności na rynkach dnia
  następnego lub dnia bieżącego"; "Ceny energii w umowach z ceną dynamiczną oferowanych przez
  Eneę odzwierciedlają wahania cenna [sic] Rynku Dnia Następnego (RDN) Towarowej Giełdy Energii S.A.
  (TGE)"; "Ceny publikowane przez TGE nie są cenami, po których rozliczany będzie Klient. [...]
  Sposób wyznaczenia ceny zawarty będzie w umowie z ceną dynamiczną/cenniku."; the client also
  pays "miesięczną opłatę handlową [...] w stałej kwocie"; distribution fees "będą wynikać z
  taryfy Operatora Systemu Dystrybucyjnego". The maximum price for households in 2025 is given as
  "0,5050 zł/kWh netto, 0,6212 zł/kWh brutto (z uwzględnieniem akcyzy)".
  Source: https://www.enea.pl/sites/default/files/2025-04/Korzy%C5%9Bci,%20koszty%20i%20ryzyka%20.pdf
- F2. URE: dynamic-price contracts are available from 24 August 2024 from every seller serving
  at least 200,000 end customers. The page text we could read does not say which market price
  the dynamic price follows.
  Source: https://www.ure.gov.pl/pl/urzad/informacje-ogolne/aktualnosci/12134,dok.html
- F3. No PSE source states how RCE is set or that it equals the TGE day-ahead price
  (ADR 0014, F3).
- F4. VAT Act, consolidated text Dz.U. 2026 poz. 1263, art. 146ef ust. 1 pkt 1: "W okresie od
  dnia 1 stycznia 2024 r. do końca roku, w którym [...]" the basic rate of art. 41 ust. 1 "wynosi
  23 %". The act has no reduced rate for electricity.
  Source: https://api.sejm.gov.pl/eli/acts/DU/2026/1263/text.pdf
- F5. Excise Act, consolidated text Dz.U. 2026 poz. 412, art. 89 ust. 3: "Stawka akcyzy na
  energię elektryczną wynosi 5,00 zł za megawatogodzinę (MWh)." The act of 28 December 2018
  (Dz.U. 2018 poz. 2538) gave art. 89 ust. 3 this wording; its art. 21: "Ustawa wchodzi w życie z
  dniem ogłoszenia, z mocą od dnia 1 stycznia 2019 r."
  Sources: https://api.sejm.gov.pl/eli/acts/DU/2026/412/text.pdf,
  https://api.sejm.gov.pl/eli/acts/DU/2018/2538/text.html
- F6. F1's figures match F4 and F5: (500 + 5) / 1000 = 0.5050 PLN/kWh net, and
  0.5050 * 1.23 = 0.6212 PLN/kWh gross. Excise is added before VAT.
- F7. EPREL, the EU product database for energy labels (public API
  `https://eprel.ec.europa.eu/api/products/{group}/{id}`):
  - dishwasher Electrolux EEG69405L (1255764): `energyCons` 0.757 kWh per cycle of the eco
    programme, `programmeDuration` 240 min;
  - washing machine AEG LFR95967UE (1411446): `energyConsPerCycle` 0.394 kWh,
    `programmeDurationRated` 228 min;
  - tumble dryer Hisense DH5I104BWAB (2268760): "Weighted energy consumption in kWh per drying
    cycle" 0.84, programme duration at rated capacity 4:59 (299 min), from its product
    information sheet.
- F8. No credible source was found for the energy of one EV charging session.
- F9. dbt unit tests are "Available from dbt v1.8"; `given` inputs take `dict`, `csv` or `sql`
  rows; `dbt build` runs a model's unit tests before building it. dbt Labs "strongly recommends
  only running unit tests in development or CI environments".
  Source: https://docs.getdbt.com/docs/build/unit-tests
- F10. Databricks `make_timestamp(year, month, day, hour, min, sec [, timezone])` returns a
  `TIMESTAMP`; the documentation does not say how a local time in a DST gap is handled.
  Source: https://docs.databricks.com/aws/en/sql/language-manual/functions/make_timestamp
- F11. `convert_timezone([sourceTz, ]targetTz, sourceTs)` returns `TIMESTAMP_NTZ`. "The input
  column is converted to TIMESTAMP_NTZ type before the time zone conversion, if the input column
  is of TIMESTAMP or DATE or STRING type", and for `sourceTz`: "If absent, the current session
  time zone is used as the source time zone." So `convert_timezone('Europe/Warsaw', ts)` on a
  `TIMESTAMP` reads the session time zone twice. The page describes `sourceTz` as "An
  expression that returns a numeric or an interval value", while its examples pass zone names.
  Source: https://docs.databricks.com/aws/en/sql/language-manual/functions/convert_timezone
- F12. `TIMESTAMP_NTZ`: "All operations are performed without taking any time zone into
  account." `unix_seconds(expr)` "Returns the number of seconds since 1970-01-01 00:00:00 UTC"
  and truncates fractions. `make_dt_interval(days, hours, mins, secs)` returns an
  `INTERVAL DAY TO SECOND`, and each unit "can be outside of its natural range".
  Sources: https://docs.databricks.com/aws/en/sql/language-manual/data-types/timestamp-ntz-type,
  https://docs.databricks.com/aws/en/sql/language-manual/functions/unix_seconds,
  https://docs.databricks.com/aws/en/sql/language-manual/functions/make_dt_interval

### Options considered

Price basis:

1. **RCE as a stand-in for the market price of a dynamic contract** (chosen).
   - Already in silver, per 15-minute period, with a source contract (ADR 0002, ADR 0014).
   - Not the price sellers use: Enea follows TGE day-ahead prices (F1), and no source equates
     RCE with them (F3).
2. **TGE day-ahead prices.**
   - The basis of at least one real offer (F1), but a new source, ingestion and contract; out of
     scope for #72.

Components of the cost:

1. **RCE + excise, then VAT** (chosen). Each value has a statutory source (F4, F5), and the order
   matches a seller's published figures (F6).
2. **Also seller margin, trading fee, distribution and capacity fees.**
   - Set per seller and per distribution operator (F1); no single sourced value exists. The
     trading fee is a fixed monthly amount (F1), so it does not change with the hour.

## Decision

### 1. Formula

Per period:

`energy_price_gross_pln_per_kwh = (price_pln_per_mwh + excise_pln_per_mwh) / 1000 * (1 + vat_rate)`

Per cycle of `n = ceil(cycle_minutes / 15)` periods:

`energy_cost_pln = energy_kwh_per_cycle / n * sum(energy_price_gross_pln_per_kwh over the n periods)`

- The cost is the energy component only, so the column is `energy_cost_pln`, not a total bill.
- Excise is the same in every period, so it cancels out of `savings_pln`; VAT scales it.
- Negative prices pass through unchanged, so a cost can be negative. No source says whether a
  seller passes a negative price on to a household (F1 says only that the contract defines it).
- Constant power: the cycle's energy is spread evenly over its periods. Real appliances draw
  most of it while heating.
- Costs are cast to `decimal(18, 6)` with one shared expression in both marts, so the cast cannot
  make the default window cheaper than the cheapest one.

### 2. Seeds

- `tariffs.csv`: `component`, `value`, `valid_from`, `valid_to` (inclusive, empty while in
  force), `source_url`. Rows: `vat_rate` 0.23 from 2024-01-01 (F4), `excise_pln_per_mwh` 5.00
  from 2019-01-01 (F5). Applied by `business_date`.
- `appliances.csv`: dishwasher, washing machine and tumble dryer from F7. EV charging is left
  out (F8).
- `default_start_local` (19:00, 17:00, 18:00) is synthetic, not measured or sourced. Values must
  start at or after 03:00 and end by midnight local time, so they avoid the hour that DST skips
  or repeats and stay in their business date. A singular test enforces this.
- EPREL gives a weighted energy per cycle for washing machines and dryers but a duration at
  rated capacity (F7); the pair is used as published.

### 3. Models

- `marts/core/fct_energy_price`: one row per period, the UTC columns and `business_date` from
  staging, the tariff components, `energy_price_gross_pln_per_kwh` and `period_start_local`.
- `marts/analytics/mart_cheapest_windows`: per `business_date` and appliance, the cheapest run of
  `n` consecutive periods inside the business date; on equal cost, the earliest start. Periods
  are numbered per business date in UTC order and a window's end is joined at index + n - 1,
  because a Spark window frame needs a constant size. Silver holds only complete days
  (ADR 0014), so consecutive indexes are consecutive UTC periods on 92-, 96- and 100-period days
  alike, and a window cannot cross into the next date.
- `marts/analytics/mart_shift_savings`: the cost from `default_start_local` on each business date,
  the cheapest window's cost, and `savings_pln = default - cheapest`. The default start is the
  business date cast to `TIMESTAMP_NTZ` plus `make_dt_interval(0, hh, mm)`, matched to
  `period_start_local`; its `period_start_utc` starts the window, which then runs over UTC
  periods. `make_timestamp` is not used (F10). A start that matches no period, or a window with
  missing periods, is dropped and fails the `equal_rowcount` test against
  `mart_cheapest_windows`.
- Marts are tables, rebuilt in full on each `dbt build`, so a rerun gives the same state
  (invariant 2).
- `_local` columns are `TIMESTAMP_NTZ`, for display only, computed without the session time
  zone (F11, F12):
  `convert_timezone('UTC', 'Europe/Warsaw', timestamp_ntz '1970-01-01 00:00:00' + make_dt_interval(0, 0, 0, unix_seconds(ts)))`.
  `unix_seconds` reads the instant, the addition is `TIMESTAMP_NTZ` arithmetic, and both zones
  are given. `convert_timezone('Europe/Warsaw', ts)` was rejected: on a `TIMESTAMP` it casts to
  `TIMESTAMP_NTZ` and takes the source zone from the session (F11). `unix_seconds` drops
  fractions; period boundaries have none (ADR 0014, F6).

### 4. Tests

- `unique` and `not_null` on keys, `dbt_utils.unique_combination_of_columns` on composite
  keys, `dbt_utils.accepted_range` for `savings_pln >= 0`, `dbt_utils.equal_rowcount` between
  staging and the fact and between the two marts.
- Singular tests: every business date has the periods of its local day and one window and one
  saving per appliance; windows lie inside their business date; tariffs match each business
  date exactly once per component; default starts fit the day.
- A dbt unit test (F9) on `mart_cheapest_windows` with fixed 92- and 100-period days: ties go
  to the earliest start, a window reaches the 100th period, and cheaper periods of the next date
  are not joined.

## Consequences

- Known limitation: costs follow RCE, not the TGE day-ahead price of a real dynamic contract,
  and leave out seller margin and distribution fees. They show when energy is cheapest and the
  relative saving, not an expected bill.
- A change in VAT or excise is a new seed row closing the old one with `valid_to`; the coverage
  test fails if a business date matches no row or two rows.
- No mart column depends on `spark.sql.session.timeZone`. This rests on the documentation
  quoted in F11 and F12; no page states it for the combined expression, and it is not checked
  locally. The unit test's expected `_local` values are `TIMESTAMP_NTZ` literals, so the first
  `gold-dev` run checks the conversion.
- The singular tests on business-date bounds still use `make_timestamp(..., 'Europe/Warsaw')`
  (F10) at local midnight, which is never in a DST gap in Europe/Warsaw.
- The gold job is unchanged, so `dbt build` also runs the unit test on dev and prod. It reads
  only its fixed inputs; excluding it from prod builds is left to a later change (F9).
- The first `gold-dev` run is recorded in the amendment of 2026-11-09 (first dev run).

## Amendments

### 2026-11-09: first dev run

- A1. `gold-dev` on `feat/72-gold-marts` ended TERMINATED SUCCESS (2026-11-09 18:40
  Europe/Warsaw): 4 models, 2 seeds, 48 tests and the unit test passed on the warehouse.
- A2. `fct_energy_price` for business date 2026-10-25, queried under
  `SET TIME ZONE 'America/New_York'`: `period_start_local` 02:00-02:45 appears twice, for UTC
  00:00-00:45 (CEST) and then 01:00-01:45 (CET); 01:45 maps to 23:45 UTC and 03:00 to 02:00 UTC.
  The stored values are correct. The model was built in the warehouse's UTC session, so session
  independence at build time still rests on the expression design (Decision 3), not on a run.
- A3. `mart_shift_savings` over 880 business dates, `savings_pln` in PLN:

  | appliance | avg | max | min |
  | --- | --- | --- | --- |
  | dishwasher | 0.4133 | 1.7474 | 0.0100 |
  | tumble_dryer | 0.4486 | 1.6426 | 0.0162 |
  | washing_machine | 0.2303 | 0.7782 | 0.0167 |
