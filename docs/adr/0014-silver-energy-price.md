# 0014. Silver energy price

## Status

Accepted (amended 2026-12-29)

## Date

2026-11-07

## Context

Issue #62. Bronze `{env}_bronze.pse_rce_pln` holds every complete raw run of `rce-pln`, one row
per page, with the body unparsed (ADR 0012). A business date can have several complete runs,
because PSE partitions are always stored again (ADR 0009). Silver needs one price per 15-minute
period, in UTC (invariant 3), from exactly one run per business date.

### Facts

Documentation, checked on 2026-11-07:

- F1. ACER Decision 02/2026 (4 February 2026), Annex I, Article 3: "The reference harmonised
  maximum clearing price for SDAC shall be +4000 EUR/MWh." and "The reference harmonised minimum
  clearing price for SDAC shall be -500 EUR/MWh." Article 4 adjusts them: the maximum "shall be
  increased by five hundred (500) EUR/MWh" and the minimum "shall be decreased by one hundred
  (100) EUR/MWh" when the clearing price passes 70 percent of the limit in at least two market
  time units on at least two days within 30 rolling days.
  Source: https://www.acer.europa.eu/sites/default/files/documents/Individual%20Decisions_annex/ACER-Decision-02-2026-AnnexI.pdf
- F2. SDAC communication note of 7 May 2026: "the current harmonised minimum clearing price for
  SDAC, equal to -500 EUR/MWh, will be lowered to -600 EUR/MWh", applying "from the 28th May
  2026, the first trading session, for the delivery date 29th May 2026."
  Source: https://www.nemo-committee.eu/assets/files/harmonised-minimum-clearing-price-for-sdac-to-be-set-to-600-eur-per-mwh-starting-from-the-28th-may-2026-(trading-date).pdf
- F3. Not found: a PSE document stating that RCE is derived from the day-ahead market (SDAC or
  the TGE fixing). PSE pages checked name RCE "Rynkowa cena energii elektrycznej dla okresu
  rozliczenia niezbilansowania" and describe RCEm as "średnią ważoną z rynkowych cen energii
  elektrycznej (RCE)", without saying how RCE itself is set.
  Source: https://www.pse.pl/oire/rcem-rynkowa-miesieczna-cena-energii-elektrycznej
- F4. Spark JSON option `mode`: "`FAILFAST`: throws an exception when it meets corrupted
  records." The page lists `from_json` among the functions that take these options and marks only
  `DROPMALFORMED` as "unsupported in the JSON built-in functions".
  Source: https://spark.apache.org/docs/4.2.0/sql-data-sources-json.html

Observations from the fixtures ([tests/fixtures/README.md](../../tests/fixtures/README.md)):

- F5. `rce_pln` is a JSON number serialised with 5 decimal places, and can be negative; the
  lowest value in the fixtures is `-761.26000` (2026-04-05).
- F6. `publication_ts_utc` has no offset and one value per file. Its fraction length depends on
  the business date. The 2026 fixtures have 3 digits (`2026-10-14 11:43:14.140`), and
  `rce-pln_2024-09-15.json` has 6 (`2024-09-14 12:03:15.483000`). `dtime_utc` has no fraction
  in any fixture.
- F7. A page boundary does not follow `business_date`: in the paged fixture, page 1 ends four
  periods into 2026-10-15.

Local checks with `pyspark==4.2.0` (classic mode, ADR 0010), 2026-11-07:

- F8. `from_json` into a `StringType` field does not keep the number text: `-761.26000` became
  `-761.26` and `1E3` became `1000.0`. The text goes through a double, so it cannot be checked
  against a pattern.
- F9. `from_json` into `decimal(12,5)` rounds extra decimals without an error: `1.123456` became
  `1.12346`. With `FAILFAST` it fails on a value that does not fit the precision
  (`1234567890.5`), on `true`, on a non-numeric string and on truncated JSON
  (`MALFORMED_RECORD_IN_PARSING`). It accepts a numeric string (`"816.59"`) and gives null for a
  missing field or a missing `value` key.
- F10. `make_timestamp(..., timezone='Europe/Warsaw')` with `unix_micros` gives 92, 100 and 96
  periods for 2026-03-29, 2026-10-25 and 2026-04-05 under a `Europe/Warsaw` session time zone.
  `try_to_timestamp` with the pattern `yyyy-MM-dd HH:mm:ssXXX` on a value with `+00:00` appended
  gives the same instant under any session time zone, and null for `1:15:00`.
- F11. The pattern `yyyy-MM-dd HH:mm:ss.SSSSSSXXX` gives the instant that Python's
  `strptime(..., "%Y-%m-%d %H:%M:%S.%f")` gives for 1, 3 and 6 fraction digits, under both
  `UTC` and `Europe/Warsaw` sessions. It gives null for 7 digits, for no fraction, for a bare
  `.` and for an unpadded hour.

Dev bronze, reported on 2026-11-07 after the first full-range silver run failed with "missing
or invalid publication_ts_utc":

- F12. `publication_ts_utc` has two formats and no nulls. `yyyy-MM-dd HH:mm:ss.SSSSSS` (6
  digits) covers business dates 2024-06-14..2024-10-23 (12672 values), and
  `yyyy-MM-dd HH:mm:ss.SSS` (3 digits) covers 2024-10-24..2026-11-06 (71912 values).
- F13. `dtime_utc` needs no such rule. Ingestion stores a page only after `parse_dtime_utc`
  accepted every `dtime_utc` in it as exactly `YYYY-MM-DD HH:MM:SS` (ADR 0002), so bronze holds
  no other format.

### Options considered

Choosing a run per business date:

1. **Latest `publication_ts_utc` from the body, ties broken by `run_id`** (chosen).
   - Follows the source's own statement of which data is newer, not the order in which we
     fetched it.
   - `run_id` is a random UUID, so the tie-break is arbitrary but deterministic.
2. **Latest bronze `ingested_at_utc` or raw run time.**
   - A rerun of an old interval would win over a newer publication fetched earlier.
3. **Union of all runs, latest value per period.**
   - Could mix two publications in one day, and hides a run that lost rows.

Price type:

1. **`decimal(12,5)` read directly by `from_json`** (chosen, see Consequences).
2. **Read `rce_pln` as a string, check its text with a pattern, then cast.** Rejected by F8: the
   original text is not available.

## Decision

### 1. Table

`{env}_silver.energy_price`, key `period_start_utc`:

| column | type | from |
| --- | --- | --- |
| `period_start_utc` | timestamp | `dtime_utc` minus 15 minutes (ADR 0002) |
| `period_end_utc` | timestamp | `dtime_utc` |
| `business_date` | date | `business_date` |
| `price_pln_per_mwh` | decimal(12,5) | `rce_pln` |
| `publication_ts_utc` | timestamp | `publication_ts_utc` |
| `source_run_id` | string | bronze `run_id` |
| `bronze_ingested_at_utc` | timestamp | bronze `ingested_at_utc` |

- No wall-clock column. Local time is derived where it is needed, from `period_start_utc`.
- Scale 5 because PSE sends 5 decimals (F5). Precision 12 leaves 7 integer digits. Price limits
  are set in EUR/MWh and can move in both directions (F1, F2), so the precision gives room for
  several adjustments instead of following the current limit. No exchange rate is assumed.
- Whether these limits bound RCE depends on RCE coming from the day-ahead market, which no PSE
  source we found states (F3).

### 2. Parsing

- `from_json(body, RCE_PLN_PAGE_SCHEMA, {"mode": "FAILFAST"})`, with the schema in `schemas.py`
  and only the used fields: `rce_pln`, `dtime_utc`, `business_date`, `publication_ts_utc`.
  Unknown fields are ignored, as in the ingestion contract (ADR 0002).
- `value` is exploded with `explode_outer`, so a page with no rows or no `value` gives a null
  row instead of disappearing (F9), which would let an older run win.
- A null or unparseable `rce_pln`, `dtime_utc`, `business_date` or `publication_ts_utc` fails the
  query with `raise_error`, naming the field, `run_id` and file.
- Timestamps get `+00:00` appended and are parsed with an explicit offset in the pattern, so the
  session time zone does not matter (F10). `dtime_utc` must match `yyyy-MM-dd HH:mm:ss`.
  `publication_ts_utc` must match `yyyy-MM-dd HH:mm:ss` followed by 1 to 6 fraction digits,
  which covers both observed formats (F12, F11); no fraction or more than 6 digits fails. `try_to_timestamp` and `try_to_date` give null on a
  bad value whether or not ANSI mode is on, and null fails as above.

### 3. Run selection

Per `business_date` (from the body, F7), the run with the latest `publication_ts_utc`; on a tie,
the greater `run_id`. All periods of that run are kept, from all its pages. Window functions and
a semi-join, no `collect`.

### 4. Completeness and quarantine

For the selected run of each business date:

- `expected_periods`: the gap between the Warsaw midnights that start and end the day, in
  15-minute periods, computed in Spark without a UDF (F10).
- `found_periods`: rows; `distinct_periods`: distinct `period_start_utc`.
- `reason`, the first that applies:
  1. `duplicate_periods`: found differs from distinct;
  2. `period_outside_business_date`: a period starts before the day's first Warsaw midnight, at
     or after the next one, or off the 15-minute grid from midnight;
  3. `period_count_mismatch`: distinct differs from expected.

An incomplete day goes to `{env}_silver.energy_price_quarantine` (`business_date`,
`source_run_id`, `bronze_ingested_at_utc`, `expected_periods`, `found_periods`,
`distinct_periods`, `reason`), and none of its periods reach silver. Silver keeps its previous
state for that day; an older complete run is not used in its place. Quarantine key:
`(business_date, source_run_id)`, insert-only MERGE.

### 5. Job and writes

- Pure functions in `spark/silver/energy_price.py`; I/O in `spark/jobs/silver_job.py`, entry
  point `silver-job`, arguments `--environment`, `--from-date`, `--to-date` (business dates, both
  ends included). The job reads bronze rows whose `raw_partition` is in the range.
- MERGE on `period_start_utc`: when matched and `price_pln_per_mwh` or `publication_ts_utc`
  differs, `updateAll`; when not matched, `insertAll`; no deletes. A rerun that selects a
  different run with the same publication and prices changes nothing, so `source_run_id` keeps
  the run that first wrote the row.
- The completeness checks guarantee one source row per `period_start_utc`: distinct periods
  inside each day's own window cannot collide with another day's.
- Bundle job `silver-${bundle.target}` (`resources/silver.yml`) with parameters `from_date` and
  `to_date`, `run_as` the transform service principal from the target (ADR 0011), which already
  has `CREATE_TABLE`, `SELECT` and `MODIFY` on `dev_silver`.

### 6. Idempotency (invariant 2)

ADR 0010 leaves MERGE without a local test, so the proof has two parts:

- Unit tests on the pure functions: reordered input, duplicated runs, an added older run, and
  the same input twice give equal output.
- Two dev runs of `silver-dev` for the same range: the second leaves both tables unchanged
  (0 new rows, same row count). The results are added to this ADR as an amendment.

## Consequences

- Known limitation (F9): silver rounds a price with more than 5 decimals to 5 without an error,
  and would accept a price sent as a JSON string. The ingestion contract (ADR 0002) covers both
  cases. `SourceRow` sets `model_config = ConfigDict(strict=True, frozen=True,
  extra="ignore")`, `RcePlnRow` declares `rce_pln` as a `Decimal`, and `decode_json` parses
  numbers with `parse_float=Decimal, parse_int=Decimal`. Checked on 2026-11-07 with
  `validate_rows`: `"816.59"` fails with `SourceSchemaError` ("Input should be an instance of
  Decimal"), so a quoted price is never stored in raw. More than 5 decimals: closed by #63
  (ADR 0002, amendment of 2026-11-09).
- A republication with a later `publication_ts_utc` replaces the day's prices. A republication
  with the same `publication_ts_utc` but different prices is decided by `run_id`, which is
  arbitrary; no such case has been seen (fixtures README, Duplicates).
- A quarantined day keeps the previous silver state, possibly from an older publication, until a
  complete newer run arrives. Ingestion already rejects incomplete runs, so the quarantine is a
  second line of defence.
- No deletes: a period that silver once held is never removed by this job.
- A `publication_ts_utc` without a fraction or with more than 6 fraction digits fails the run.
  Neither has been observed (F12).
- The MERGE, table creation and the reads run only on Databricks; the dev runs above are the
  check.

## Amendments

### 2026-11-07: dev runs

Dev runs of `silver-dev` (Decision 6):

- Run 1, 2026-10-24..2026-10-26: 292 new rows (96 + 100 + 96). Run 2, same range: 0 new rows;
  `DESCRIBE HISTORY` version 2, the MERGE, inserted 0 and updated 0. Invariant 2 holds on dev.
- Full range 2024-06-14..2026-11-06: the first run failed on the 6-digit `publication_ts_utc`
  (F12). After the fix, 83808 new rows and 84100 in total. That equals 876 x 96 + 3 x 4 - 2 x 4:
  three 100-period days and two 92-period days.
- Checks after the full range: 876 distinct business dates, 0 quarantine rows, 0 null prices,
  minimum price -1457.59 PLN/MWh.

### 2026-12-29: ingestion rejects what silver would fail on

Ingestion did not check `publication_ts_utc`, which Decision 2 requires, and accepted an empty page
next to a complete one. Raw is append-only, so such a run would have failed silver for every date
in the range on each run. Local runs on edited fixture rows confirmed it; no stored file has such a
record (179,052 PSE rows in dev raw).

- `publication_ts_utc` is a required field of both PSE models, in the format silver parses: 1 to 6
  fraction digits (F12). A page without rows fails the run. This applies to `his-wlk-cal` too
  (ADR 0018).
- A `dtime_utc` off the 15-minute grid or outside the Warsaw day fails the run. Before, ingestion
  stored such a day and silver quarantined it with only a warning in the log.
- The error names the report, the date and the command that fetches the day again.
- Silver is unchanged and still fails on a bad record. A test feeds one list of bad
  records to ingestion and to silver; a new rule in silver needs a new case there.
- Rejected: a quarantine of single rows. A PSE day without one period is incomplete anyway.
