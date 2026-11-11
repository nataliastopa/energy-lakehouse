# 0018. Silver grid generation

## Status

Accepted (amended 2026-11-09)

## Date

2026-11-09

## Context

Issue #80. Bronze `{env}_bronze.pse_his_wlk_cal` holds every complete raw run of `his-wlk-cal`,
one row per page, with the body unparsed (ADR 0012). Silver needs one row per 15-minute period
with the generation and demand values, chosen the same way as `energy_price` (ADR 0014).

### Facts

Documentation, checked on 2026-11-09:

- F1. The PSE API site's UI labels, recorded in
  [tests/fixtures/README.md](../../tests/fixtures/README.md) (Documentation and units) from
  `https://api.raporty.pse.pl/assets/index-D9OvjZ5P.js`: `pv` "Total generation of photovoltaic
  sources", `wi` "Total generation of Wind Sources", `demand` "ZKSE power demand". No unit is
  given for any `his-wlk-cal` field.
- F2. Not found: formal PSE documentation of `his-wlk-cal` fields or their units. The OpenAPI spec
  at `https://api.raporty.pse.pl/api/openapi` has field names and types only, and a web search on
  2026-11-09 found no PSE page describing them.

Observations from the four `his-wlk-cal` fixtures (384 rows):

- F3. `pv`, `wi` and `demand` are JSON numbers serialised with 5 decimal places, non-null in every
  row. The largest integer parts have 4 (`pv` up to 9500.22, `wi` up to 8415.67) and 5 digits
  (`demand` up to 22664.8). No value is negative.
- F4. `publication_ts_utc` has 3 fraction digits and one value per file. Day lengths and the
  `dtime_utc` layout are the same as `rce-pln` (92, 96 and 100 periods).

## Decision

### 1. Table

`{env}_silver.grid_generation`, key `period_start_utc`:

| column | type | from |
| --- | --- | --- |
| `period_start_utc` | timestamp | `dtime_utc` minus 15 minutes (ADR 0002) |
| `period_end_utc` | timestamp | `dtime_utc` |
| `business_date` | date | `business_date` |
| `pv_generation_mw` | decimal(12,5) | `pv` |
| `wind_generation_mw` | decimal(12,5) | `wi` |
| `demand_mw` | decimal(12,5) | `demand` |
| `publication_ts_utc` | timestamp | `publication_ts_utc` |
| `source_run_id` | string | bronze `run_id` |
| `bronze_ingested_at_utc` | timestamp | bronze `ingested_at_utc` |

- Only the fields the ingestion model `HisWlkCalRow` validates are used: `pv`, `wi`, `demand`.
- MW follows ADR 0002 and the labels in F1; no PSE source states the unit (F2).
- Scale 5 because PSE sends 5 decimals (F3). Precision 12 leaves 7 integer digits. That is
  headroom, not a physical limit: the largest observed values have 5 integer digits (F3 and the
  dev maxima in the amendment of 2026-11-09), so decimal(12,5) leaves ample room. No sign rule,
  because no source says these values cannot be negative.
- Quarantine `{env}_silver.grid_generation_quarantine` has the same columns and key as
  `energy_price_quarantine` (ADR 0014, Decision 4).

### 2. Same rules as ADR 0014

Parsing (`from_json` with `FAILFAST`, `raise_error` on a null or invalid used field, timestamps
with an explicit offset, `publication_ts_utc` with 1 to 6 fraction digits), run selection (latest
`publication_ts_utc`, then `run_id`), completeness from Warsaw midnights in Spark and the
quarantine reasons are those of ADR 0014, Decisions 2 to 4.

### 3. Shared code

- The logic both tables need lives in `spark/silver/pse_days.py`: page parsing (the report name
  and the field go into the error), `select_latest_runs`, `check_completeness`,
  `count_expected_periods` and the split into complete and quarantined days.
- `energy_price.py` and `grid_generation.py` only name their page schema, field-to-column
  mapping and table schemas. `energy_price.py` keeps exporting `count_expected_periods`, and its
  behaviour and error messages are unchanged.

### 4. Job and writes

- `silver-job` takes `--report {rce-pln,his-wlk-cal}`, default `rce-pln`, so the existing bundle
  job and the transform trigger, which send no report, keep loading `energy_price`.
- MERGE on `period_start_utc`: when matched and `pv_generation_mw`, `wind_generation_mw`,
  `demand_mw` or `publication_ts_utc` differs, `updateAll`; when not matched, `insertAll`; no
  deletes. Quarantine: insert-only MERGE on `(business_date, source_run_id)`.
- `resources/silver.yml` gets the job parameter `report`, default `rce-pln`.

### 5. Contract

`HisWlkCalRow` limits `pv`, `wi` and `demand` to `max_digits=12, decimal_places=5`, as #63 did for
`rce_pln` (ADR 0002, amendment of 2026-11-09: his-wlk-cal limits). Without it, Spark would round
extra decimals silently (ADR 0014, F9).

### 6. Idempotency

Unit tests on the pure functions as in ADR 0014, Decision 6: reordered input, duplicated runs, an
added older run, and the same input twice give equal output, under `UTC` and `Europe/Warsaw`
session time zones. Two dev runs of `silver-dev --report his-wlk-cal` for the same range check
the MERGE; the results are in the amendment of 2026-11-09.

## Consequences

- The MW unit and the meaning of each field rest on UI labels only (F1, F2).
- No DAG runs grid generation yet: the transform trigger and `airflow/` are unchanged. Wiring
  `his-wlk-cal` into the transform DAG is a separate issue.
- A value with more than 7 integer digits fails ingestion and, if it ever reached bronze,
  `from_json` with `FAILFAST`.
- The consequences of ADR 0014 on republication, quarantine and no deletes apply unchanged.
- The MERGE, table creation and the reads run only on Databricks; the dev runs below are the
  check.

## Amendments

### 2026-11-09: dev runs

Dev runs of `silver-dev` from this branch (Decision 6):

- The deploy from the branch changed one resource: the `report` parameter of the silver job.
- Run 1, `his-wlk-cal` 2026-10-24..2026-10-26: 292 new rows (96 + 100 + 96). Run 2, same range:
  0 new rows; `DESCRIBE HISTORY` version 3, the MERGE, inserted 0 and updated 0. Invariant 2
  holds on dev.
- Full range 2024-06-14..2026-11-10: 84000 new rows and 84292 in total, for 878 business dates
  through 2026-11-08; 0 quarantine rows.
- Observed range in dev silver, 2024-06-14..2026-11-08, rounded to whole MW: maximum
  `demand_mw` 27734, `pv_generation_mw` 14565, `wind_generation_mw` 8906; minimum
  `pv_generation_mw` 0.0. All have at most 5 integer digits, well inside `decimal(12,5)`.
- Regression: the silver job without the `report` parameter (default `rce-pln`) for
  2026-11-03..2026-11-10 added 0 rows to `energy_price`, 84484 in total.

### 2026-11-09: scheduled by the transform DAG (#82)

- In Decision 4, the statement that the transform trigger sends no report is superseded: the
  trigger now always sends `report`, from the request. The rest of Decision 4 stands.
- The Consequences line that no DAG runs grid generation yet is superseded: the `transform` DAG
  runs `silver_grid_generation` after `his_wlk_cal` (ADR 0013, amendment 2026-11-09: silver grid
  generation (#82)).
