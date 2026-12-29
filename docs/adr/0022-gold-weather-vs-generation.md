# 0022. Gold: weather vs generation

## Status

Accepted (amended 2026-12-29). Current-hour data ends on 2026-12-29 (ADR 0024).

## Date

2026-11-11

## Context

Issue #95. Silver `{env}_silver.weather_hourly` holds IMGW synoptic observations per station and
UTC hour (ADR 0021); gold `fct_grid_generation` holds PSE PV and wind generation per 15-minute
period (ADR 0019). Gold needs a daily view of how weather relates to PV and wind generation. The
dashboard is not changed here.

### Facts

- F1. `weather_hourly` has one row per `(station_id, observed_at_utc)`, on whole UTC hours, with
  nullable `temperature_c`, `wind_speed_ms` and `cloud_cover_oktas`. Current-hour (API) rows have
  no cloud cover, and NOG code 9 (sky obscured) gives a null `cloud_cover_oktas` (ADR 0021,
  Decision 1).
- F2. PSE values are average power per 15-minute period, so an hour has four periods
  (ADR 0019).
- F3. Weather coverage has gaps: on dev the archive ends 2026-10-31T23 and current-hour data
  starts 2026-11-04T14 (ADR 0021, dev runs), and current-hour ingestion runs only while the laptop
  is on (standards, Environment constraints).
- F4. The station set includes mountain summit stations, e.g. `510` Śnieżka with the highest wind
  speed on dev (ADR 0021, dev runs).
- F5. IMGW's station list `wykaz_stacji.csv` has three unlabelled fields per row: a nine-digit
  code, a name and a four- or five-digit code. It has no altitude. No other file in
  `dane_meteorologiczne/` (`Opis.txt`, `UWAGA!.txt`, `lista_zmian.txt`, the `mapa_zawartosci_*`
  PDFs and the data directories) is a station list with altitude. Checked 2026-11-11.

## Decision

### 1. Models

- `staging/imgw/stg_imgw__weather_hourly` (view): source `imgw.weather_hourly` in
  `{env}_silver`, the eleven silver columns with explicit casts, rename and cast only.
- `marts/analytics/mart_weather_vs_generation` (table), one row per `business_date`:
  1. Generation per UTC hour: `avg` of `wind_generation_mw` and `pv_generation_mw` over the
     periods of `fct_grid_generation` whose `period_start_utc` truncates to the hour; only hours
     with all four periods (F2), so an hour never describes part of itself.
  2. Weather per UTC hour: `avg` over stations of `temperature_c`, `wind_speed_ms` and
     `cloud_cover_oktas`, each ignoring its own nulls (F1), and `station_count`, the stations
     with a row in the hour, nulls or not.
  3. Inner join on the UTC hour, then group by `business_date`, the date of
     `to_warsaw_local(hour_start_utc)`: `avg_wind_speed_ms`, `avg_cloud_cover_oktas`,
     `avg_temperature_c`, `avg_station_count`, `avg_wind_generation_mw`,
     `avg_pv_generation_mw` and `hour_count`. `avg_station_count` shows the day's weather
     coverage: how many stations its averages rest on.
  4. `has_full_station_coverage`: `avg_station_count >= 40`. The threshold is a design
     choice, not from an IMGW source: about 2/3 of the 62-station synoptic network seen in the
     current-hour API (ADR 0021, F9). It is a Jinja constant at the top of the model.
     Every hour weighs the same, whatever its station count.
- Output types: MW averages keep `decimal(12, 5)` as in ADR 0019; weather averages are
  `decimal(8, 4)`, a design choice, not from a source: inputs have one decimal and four digits
  are ample for an average.
- All stations count, mountain stations included: no IMGW source gives station altitude (F5), so
  no station is excluded and no station id is hard-coded.

### 2. Tests

- `unique` and `not_null` on `business_date`; `relationships` to `fct_grid_generation`;
  `not_null` on both generation averages, on `avg_station_count`, which every matched hour
  has, and on `has_full_station_coverage`. Weather averages have no `not_null`, because `avg_cloud_cover_oktas` is null on days
  with API rows only (F1).
- `hour_count` between 1 and 25 (error), and at least 23 with **warn** severity: a day with fewer
  hours is partial because weather is missing for some hours (F3), which is expected, not a
  defect.
- `stg_imgw__weather_hourly`: `unique_combination_of_columns` and `not_null` on
  `(station_id, observed_at_utc)`.
- Singular test `assert_weather_mart_business_date_matches_pse` (error): for every hour the mart
  uses, the date of `to_warsaw_local(hour_start_utc)` must equal `fct_grid_generation.business_date`
  of each of the hour's periods, so the mart's days are the PSE business dates.
- A dbt unit test on the mart: four periods give one hour with their averages; an hour with
  three periods is dropped; two stations, one with null wind and cloud, average temperature over
  both and wind and cloud over the other only, and `avg_station_count` is 2; an hour with
  weather but no generation does not count; a day with exactly 40 stations has
  `has_full_station_coverage` true and the two-station day false.

## Consequences

- Known limitation: mountain stations are included (F4, F5), so averages of wind speed and
  temperature are pulled toward summit conditions; the station set also changes when a station
  stops reporting.
- The hourly weather average is unweighted over whichever stations reported; it is a national
  indicator, not the weather where PV and wind farms are.
- `avg_cloud_cover_oktas` is null for days covered only by current-hour data, and partly
  covered days mix archive and API hours.
- Partial days (F3) average fewer hours; `hour_count` shows it and the warn test lists them.
- The UTC reading of the IMGW hour is still unverified (ADR 0021, issue #93); if it is wrong,
  weather is shifted against generation.
- Nothing here was run on the warehouse: the unit test, the data tests and the singular test are
  first checked by the next `gold-dev` run. The unit test runs on every `dbt build`, as in
  ADR 0016.
- The dashboard does not use the new mart yet; adding it is a separate change.

## Amendments

### 2026-11-11: first dev run

- A1. `gold-dev` on `feat/95-gold-weather` ended TERMINATED SUCCESS: the unit test and
  `assert_weather_mart_business_date_matches_pse` passed on the warehouse.
- A2. `mart_weather_vs_generation` has 674 business dates, 2025-01-01..2026-11-09; 5 are partial
  (`hour_count` < 23).
- A3. Coverage: 2025 comes from a single station-year file (station `295`), so its 365 days
  have `avg_station_count` 1.0; the 309 days of 2026 average 57.4 stations.
- A4. Correlations per business date:

  | days | wind speed vs wind generation | cloud cover vs PV | temperature vs PV |
  | --- | --- | --- | --- |
  | full coverage (>= 40 stations), 309 | 0.856 | -0.615 | 0.748 |
  | sparse, 365 | 0.530 | -0.556 | 0.665 |
  | all, 674 | 0.583 | -0.581 | 0.694 |

### 2026-11-11: dashboard widget (#98)

The Consequence that the dashboard does not use the new mart no longer holds.

- A5. Dataset `wind_vs_wind_generation` (`dashboards/datasets/wind_vs_wind_generation.sql`) reads
  `mart_weather_vs_generation` and keeps only days with `has_full_station_coverage`, the 309-day
  set of A4. Its `date_range` parameter is driven by the existing Date range filter.
- A6. Widget 8, "Daily wind speed vs wind generation", is a Scatter of `avg_wind_speed_ms`
  against `avg_wind_generation_mw` on raw values (`dashboards/README.md`). The JSON was
  re-exported into `dashboards/energy_prices.lvdash.json`, so the drift test
  (`tests/unit/test_dashboard_datasets.py`, ADR 0017) covers the new dataset.

### 2026-12-29: UTC reading checked (#93)

The Consequence "The UTC reading of the IMGW hour is still unverified" no longer holds: the check in
[ADR 0021](0021-silver-weather.md), amendment 2026-12-29, supports UTC. It is still an inference,
because IMGW does not state the time zone; if it holds, weather is not shifted against generation.

### 2026-12-29: partial days leave the chart

`has_full_station_coverage` counts stations, not hours, so a day with weather for one hour was
drawn in widget 8 next to full days. The dataset filter in A5 no longer holds.

- A7. New column `has_full_hour_coverage`: true when `hour_count` equals the length of the
  Europe/Warsaw day, 23, 24 or 25 hours, taken from the day's number of PSE periods (92, 96 or 100;
  silver keeps only complete days, ADR 0018). A fixed minimum of 23 was rejected: a 24-hour day
  without one hour and a 25-hour day without two would pass. Partial days stay in the mart; the
  dashboard dataset leaves them out. `has_full_station_coverage` keeps its meaning.
  `assert_weather_full_days_match_calendar` checks the column against the calendar, and a unit test
  covers full and partial 23-, 24- and 25-hour days. The warn test of Decision 2 moves from
  `hour_count >= 23` to this column, so it lists every partial day.
- A8. Correlation of wind speed and wind generation on dev, with and without partial days, both
  rows computed from raw files. The 2026-11-11 row gave the counts of A2 and the 0.856 of A4 again;
  a query on `dev_gold` gave the same numbers as the 2026-12-29 row.

  | data of | days on the chart | partial | correlation | full days | correlation, full days |
  | --- | --- | --- | --- | --- | --- |
  | 2026-11-11 | 309, to 2026-11-09 | 5 (1 to 13 hours) | 0.856 | 304 | 0.855 |
  | 2026-12-29 | 335, to 2026-12-01 | 1 (2026-12-01, 1 hour) | 0.856 | 334, to 2026-11-30 | 0.859 |

- A9. An archive file ends at 23:00 UTC, already the next Warsaw day. Without current-hour rows for
  the rest of that day, it stays partial until the next month's file is loaded.

## Sources

Checked 2026-11-11.

- https://danepubliczne.imgw.pl/data/dane_pomiarowo_obserwacyjne/dane_meteorologiczne/ and
  `.../wykaz_stacji.csv` (F5)
