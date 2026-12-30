# 0002. PSE time fields, paging and data contract

## Status

Accepted (amended 2026-11-09)

## Date

2026-11-03

## Context

Observations from real PSE API v2 responses for `rce-pln` and `his-wlk-cal` are recorded in
[tests/fixtures/README.md](../../tests/fixtures/README.md). The relevant ones:

- Rows are 15-minute periods. `dtime` and `dtime_utc` mark the end of the period, and no timestamp
  carries a timezone offset.
- On the 25-hour DST day (2026-10-25), `dtime` contains values like `"2026-10-25 02a:15:00"`, and
  `period` labels are inconsistent with `dtime` on both DST days. `dtime_utc` increases in regular
  15-minute steps on every observed day.
- A `business_date` has 92, 96 or 100 rows on the 23-, 24- and 25-hour days.
- Responses are paged with `nextLink` and an `$after` cursor. The default page size is 100 rows, so
  a 25-hour day fills exactly one page.
- The OpenAPI spec gives field names and types only. The PSE web UI labels `rce_pln` with
  `PLN/MWh`. It gives no units for `his-wlk-cal`; its field labels describe them as power.

## Decision

- `dtime_utc` is the only time field we parse. `dtime`, `period` and `period_utc` are never parsed.
  (Later, `publication_ts_utc` is parsed too: [ADR 0014](0014-silver-energy-price.md), decision 2
  and amendment 2026-12-29.)
- `dtime_utc` marks the end of a 15-minute period: `period_start_utc = dtime_utc - 15 minutes`.
- The client always follows `nextLink` until it is absent.
- Expected periods per `business_date` are derived from the length of that day in Europe/Warsaw
  (92, 96 or 100). A different count fails the completeness check.
- Monetary and power values are parsed as `Decimal`, not `float`.
- Data contract: a missing field or a changed type for a field we use fails ingestion. An unknown new
  field only logs a warning.

## Consequences

- A schema change in a field we use stops ingestion until the contract is updated. This is
  intentional: we prefer a failed run to silently wrong data.
- The completeness check needs a timezone-aware calendar for Europe/Warsaw (`zoneinfo`), with tests
  for the 23- and 25-hour days.
- Range queries for backfill span many pages, so the number of requests grows with the range and the
  client's rate limit applies to every page.
- Storage layers need a decimal type for these values; precision and scale are decided when the
  silver schema is defined.
- Known limitation: `rce_pln` in PLN/MWh comes from PSE UI labels; `his-wlk-cal` in MW is inferred
  from labels that describe the fields as power, and no PSE source states it.

## Amendments

### 2026-11-09: rce_pln limits (#63)

- `rce_pln` is limited to `max_digits=12, decimal_places=5`, matching silver `decimal(12,5)`
  (ADR 0014): at most 5 decimals and 7 integer digits. A value outside it fails validation with
  `SourceSchemaError`, so the run stores nothing.
- Checked with `pydantic==2.14.2` in strict mode: a value passes when it fits either as written
  or with trailing zeros stripped, so `1.1234500` passes; it fits `decimal(12,5)` without
  rounding. The sign is not counted as a digit.
- `his-wlk-cal` fields have no limits yet.

### 2026-11-09: his-wlk-cal limits (#80)

- `pv`, `wi` and `demand` are limited to `max_digits=12, decimal_places=5`, matching silver
  `decimal(12,5)` (ADR 0018), with the same rules as `rce_pln` above: a value outside it fails
  validation with `SourceSchemaError`, and trailing zeros beyond scale 5 pass.
- Every row of the four `his-wlk-cal` fixtures passes. The other `his-wlk-cal` fields are not
  validated and have no limits.
