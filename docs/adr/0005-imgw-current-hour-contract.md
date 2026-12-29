# 0005. IMGW current-hour data contract

## Status

Accepted (amended 2026-12-29), amended by ADR 0008. Current hours are no longer collected since
2026-12-29 (ADR 0024); the contract still describes the stored ones.

## Date

2026-11-04

## Context

Observations from a real response of `https://danepubliczne.imgw.pl/api/data/synop` are recorded in
[tests/fixtures/README.md](../../tests/fixtures/README.md). The relevant ones:

- The response is a bare JSON array, one object per station, with no envelope or paging.
- Every value is a JSON string, numbers included, with a variable number of decimal places.
- The only missing value seen is JSON `null`: `cisnienie` at three mountain stations. The sample
  cannot show whether other fields can be null.
- All 62 stations share one `data_pomiaru` and one `godzina_pomiaru`. The hour is an hour only,
  with no minutes, offset or timezone.
- The API documents no date or hour parameter: it serves only the newest hour.
- No IMGW page or file states the timezone of `godzina_pomiaru`.
- From the manual dev run, not in the fixtures README: at 2026-11-04 14:19:39 UTC the API served
  `measured_at` 2026-11-04T14, a lag of 19 minutes if read as UTC. On 2026-11-03 the lag was about
  1 h 4 min. The lag varies between runs.

## Decision

- Used fields and types: `id_stacji` (non-empty string), `data_pomiaru` (date, `YYYY-MM-DD`),
  `godzina_pomiaru` (one or two digits, 0 to 23), `temperatura` and `predkosc_wiatru` (`Decimal`
  from a string matching `-?[0-9]+(\.[0-9]+)?`, or `null` for a missing measurement). A JSON number
  in place of a string is a contract break. Other fields are not used; `cisnienie` is not validated.
- `data_pomiaru` plus `godzina_pomiaru` is treated as UTC. This is an inference. The evidence, from
  the fixtures README: the newest hour was 1 h old at fetch time if read as UTC and 3 h old if read
  as Warsaw time; the archive has exactly 24 hours on both 2025 DST days; 12-hour extremes and
  6-hour precipitation appear only at the WMO main standard times 00, 06, 12 and 18 UTC.
- No row-count completeness check, because the number of stations is not fixed. Instead, every row
  must have the same `data_pomiaru` and `godzina_pomiaru`, and `id_stacji` must be unique. An empty
  array also fails. A violation raises `SourceIncompleteError` and nothing is stored.
- The raw partition is `measured_at=YYYY-MM-DDTHH`, taken from the validated response, not from
  the clock.

## Consequences

- If the UTC inference is wrong, every weather row is shifted by the Warsaw offset (1 h in winter,
  2 h in summer) against the PSE data. The DST evidence rules out Warsaw civil time but not a fixed
  UTC+1. The lags observed so far between the run time and `measured_at`, both read as UTC, are
  about 1 h 4 min (2026-11-03) and 19 minutes (2026-11-04). A `measured_at` later than the run time
  in UTC would prove the inference wrong. The ingest checks this on every run: a `measured_at`
  later than the current UTC time raises `SourceFutureTimeError` and nothing is stored. The archive
  cannot confirm it, because its `GG` hour rests on the same inference.
- A run made just before IMGW publishes a new hour stores the previous hour again under a new
  `run_id`, so the same measurement can be in more than one run directory.
- A station that disappears from the response is not detected at ingestion.
- An hour that no run fetched cannot be fetched later from this API.
- A new number format (for example an exponent or a comma) stops ingestion until the contract is
  updated.

## Amendments

### 2026-12-29: archive compared with the API (#93)

The November 2026 archive has the same clock as the API: temperature is equal in all 5472 pairs of
station and hour. As the Consequences say, that alone cannot confirm UTC. The support comes from the
hours at which the archive reports extremes and ground temperatures, which fit UTC and not a fixed
UTC+1. The decision does not change. Details: [ADR 0021](0021-silver-weather.md), amendment
2026-12-29.
