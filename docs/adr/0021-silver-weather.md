# 0021. Silver weather

## Status

Accepted (amended 2026-12-29). Bronze `synop` no longer runs daily (ADR 0024).
Scheduled silver weather covers every month the archive ingest requests (ADR 0025).

## Date

2026-11-11

## Context

Issue #92. Bronze holds IMGW synoptic data in two tables (ADR 0012): `{env}_bronze.imgw_synop`,
one row per current-hour run with the API's JSON body, and `{env}_bronze.imgw_synop_archive`, one
row per archive version with the CSV member decoded from `cp1250`. Silver needs one row per
station and UTC hour (invariant 3), from either source, with a fixed precedence.

### Facts

IMGW documentation, read on 2026-11-11 from
`https://danepubliczne.imgw.pl/data/dane_pomiarowo_obserwacyjne/dane_meteorologiczne/`
(Windows-1250 text files):

- F1. `terminowe/synop/s_t_nagłówek.csv` lists 107 column names; `terminowe/synop/s_t_format.txt`
  describes them. The columns used here, by position in the file (from 0):

  | index | name | description in `s_t_format.txt` | unit |
  | --- | --- | --- | --- |
  | 0 | `NSP` | Kod stacji | |
  | 1 | `POST` | Nazwa stacji | |
  | 2 | `ROK` | Rok | |
  | 3 | `MC` | Miesiąc | |
  | 4 | `DZ` | Dzień | |
  | 5 | `GG` | Godzina | |
  | 21 | `NOG` | Zachmurzenie ogólne | oktanty (oktas) |
  | 22 | `WNOG` | Status pomiaru NOG | |
  | 25 | `FWR` | Prędkość wiatru | m/s |
  | 26 | `WFWR` | Status pomiaru FWR | |
  | 29 | `TEMP` | Temperatura powietrza | °C |
  | 30 | `WTEMP` | Status pomiaru TEMP | |

- F2. Status values (`s_t_format.txt`, `Opis.txt`): `8` "brak pomiaru" (no measurement), `9`
  "brak zjawiska" (no phenomenon), and in `Opis.txt` a space for a value. `UWAGA!.txt`: missing
  values used to be written `,0,"8",` and `,0,"9",` and are now `,,"8",` and `,,"9",`.
- F3. No IMGW page states the time zone of the archive `GG` column or of the API's
  `godzina_pomiaru`. Checked: `s_t_format.txt`, `Opis.txt`, `UWAGA!.txt` and
  `https://danepubliczne.imgw.pl/apiinfo`. The only time-base statement is for sunshine duration
  (`USLN`), which is recorded in local solar time.
- F4. IMGW's Rocznik Meteorologiczny 2025 gives the synoptic observation terms in UTC: its tables
  use the eight terms "00, 03, 06, 09, 12, 15, 18 i 21 UTC" and, for selected stations, 00, 06, 12
  and 18 UTC. This describes the yearbook, not the `GG` column.
- F5. By WMO convention, surface synoptic observations are made at the main standard times 0000,
  0600, 1200 and 1800 UTC, and normally at the intermediate times 0300, 0900, 1500 and 2100 UTC
  (AMS Glossary of Meteorology, "Main standard time" and "Synoptic station"; read in search
  results, the pages refuse direct requests with HTTP 403).
- F6. WMO code table 2700 (total cloud cover `N`): codes 0 to 8 are oktas, 9 is "Sky obscured by
  fog and/or other meteorological phenomena".

Observations from the fixtures (`tests/fixtures/imgw/`):

- F7. Both archive members (`s_t_295_2025.csv`, 8759 rows; `s_t_02_2026.csv`, 38303 rows) have
  one CRLF per row and no other line breaks, no repeated (`NSP`, `ROK`, `MC`, `DZ`, `GG`), and
  `GG` `00` to `23`. `TEMP` always has one decimal (-27.7 to 34.0), `FWR` is a whole number (0 to
  26). `NOG` is a single digit; with status `8` its value is empty (4014 and 16729 rows). `NOG`
  `9` appears in 941 rows of 2026-02 and none of 2025. No `0` with status `8` or `9` in these
  columns.
- F8. The API fixture (62 stations): `temperatura` has one decimal or none, `predkosc_wiatru` is
  a whole number, and there is no cloud field (fixtures README, Response shape).
- F9. Station identifiers: every API `id_stacji` is `12` plus three digits; every 2026-02 `NSP` has
  9 digits, and their last three digits are unique (57 stations). 56 of the 62 API stations
  match a 2026-02 `NSP` by those three digits, and every match has the same station name (case
  and diacritics aside). The other six, `12001` Platforma, `12210` Resko, `12215` Szczecinek,
  `12285` Ostrołęka, `12345` Koło and `12695` Przemyśl, have no row in that month. IMGW does not
  document the link (fixtures README, ADR 0006 I5).

Local checks with `pyspark==4.2.0` (classic mode, ADR 0010):

- F10. `from_csv` with the 107-column schema and `FAILFAST` parses the full yearly fixture,
  including the quoted cloud descriptions with commas, and fails with
  `MALFORMED_RECORD_IN_PARSING` on a row with 106 or 108 fields.

## Decision

### 1. Table

`{env}_silver.weather_hourly`, key `(station_id, observed_at_utc)`:

| column | type | current (API) | archive |
| --- | --- | --- | --- |
| `station_id` | string | last 3 digits of `id_stacji` | last 3 digits of `NSP` |
| `source_station_code` | string | `id_stacji` (`12295`) | `NSP` (`353230295`) |
| `station_name` | string | `stacja` | `POST` |
| `observed_at_utc` | timestamp | `data_pomiaru`, `godzina_pomiaru` | `ROK`, `MC`, `DZ`, `GG` |
| `temperature_c` | decimal(4,1), null | `temperatura` | `TEMP` |
| `wind_speed_ms` | decimal(4,1), null | `predkosc_wiatru` | `FWR` |
| `cloud_cover_oktas` | int, null | null | `NOG` 0 to 8 |
| `is_sky_obscured` | boolean, null | null | `NOG` = 9 |
| `source` | string | `current` | `archive` |
| `source_run_id` | string | bronze `run_id` | bronze `run_id` |
| `bronze_ingested_at_utc` | timestamp | bronze `ingested_at_utc` | bronze `ingested_at_utc` |

- Scale 1 because both sources send at most one decimal (F7, F8); a value with more decimals fails
  the query instead of being rounded by the cast (ADR 0014, F9). Precision 4 is headroom over
  every observed value, not a physical limit. Wind speed keeps scale 1 although both sources send
  whole numbers, so a decimal from either one is not lost.
- `cloud_cover_oktas` is an integer: `NOG` is a code in oktas (F1, F6), not a measured quantity.
  Code 9 is not an amount of cloud, so it gives `cloud_cover_oktas` null and `is_sky_obscured`
  true (F6); codes 0 to 8 give `is_sky_obscured` false. Both are null when `NOG` is missing and
  for every current row, since the API has no cloud field (F8).
- `station_id` is the three-digit station number, which links the two sources (F9);
  `source_station_code` keeps the code as each source sent it. An API id that is not `12` plus
  three digits, or an `NSP` that is not nine digits, fails the query.
- `station_name` is taken as the winning source sent it, so its spelling follows the source
  (`Białystok` from the API, `BIAŁYSTOK` from the archive).

### 2. Time

`GG` and the API hour are read as UTC hours. This rests on the WMO convention (F5), the IMGW
yearbook (F4) and the evidence in ADR 0005; no IMGW page says it for the `GG` column itself (F3).
The hour gets `+00:00` appended and is parsed with an explicit offset, so the session time zone
does not matter. A dev check that compares the two sources is in Decision 8.

### 3. Parsing

- Current: `from_json` with only the used fields as strings and `FAILFAST`; `explode_outer`, so
  an empty array fails instead of disappearing. JSON null is a missing measurement (ADR 0005).
  The hour is one or two digits, zero-padded before parsing.
- Archive: the body is split on CRLF (F7) and each line parsed by `from_csv` with all 107 columns
  as strings and `FAILFAST` (F10). The empty string after the final CRLF is dropped; ingestion
  rejects any row without 107 fields (ADR 0006), so there is no other empty line.
- Values are checked against a pattern before the cast: temperature `-?[0-9]{1,3}(\.[0-9])?`,
  wind speed `[0-9]{1,3}(\.[0-9])?`, `NOG` one digit.
- Archive status rules (F2), per value and status pair:
  - status `8` or `9` with an empty value or `0` (the older form): null, never 0;
  - empty status with a valid value: the value;
  - anything else (a value with status `8` or `9`, an empty value without a status, an unknown
    status): the query fails, naming the column, `run_id` and file.
- A null or invalid key part (`NSP`, `id_stacji`, the hour, the station name) fails the query
  with `raise_error`. So does a station and hour that appears twice in one run.
- Bronze rows are deduplicated first: the bronze key makes an identical row the same file read
  twice, never a second run.

### 4. Precedence

For each `(station_id, observed_at_utc)`, the first row in this order:

1. archive before current;
2. within archive, the latest `last_modified` from `raw_partition`, then the greater `sha256`,
   then the greater `run_id`, whatever the layout (monthly or station-year, ADR 0006 point 5);
3. within current, the latest bronze `ingested_at_utc`, then the greater `run_id`. The body has
   no publication time, so the latest bronze load stands in for the newest run.

The tie-breaks after `last_modified` and `ingested_at_utc` are arbitrary but deterministic.

### 5. Date range

`silver-job --report synop --from-date --to-date` takes UTC days of `observed_at_utc`, both ends
included, and applies them to both sources:

- current: runs whose `measured_at=` partition lies in the range, read from the partition string;
- archive: versions whose file covers part of the range, from `raw_partition`: the month of a
  monthly file, the year of a station-year file;
- then only rows whose `observed_at_utc` is in the range.

The archive has no date partition, but its file name gives the month or year, so a scheduled run
reads a few files instead of every version. The precedence is per key, so filtering by hour
does not change which row wins.

### 6. Writes

MERGE on `(station_id, observed_at_utc)`: when matched and any of `station_name`,
`temperature_c`, `wind_speed_ms`, `cloud_cover_oktas`, `is_sky_obscured`, `source` or
`source_run_id` differs, `updateAll`; when not matched, `insertAll`; no deletes. The comparison is
null-safe (`eqNullSafe`): a plain `!=` is null when either side is null, so a value arriving for
a null would never update. The PSE tables use the same function; their compared columns are never
null, so their behaviour is unchanged. There is no quarantine table: a broken row fails the run.

### 7. Idempotency

Unit tests on the pure functions with the real fixtures and in-memory edits, under `UTC` and
`Europe/Warsaw` session time zones: reordered and repartitioned input, duplicated bronze rows, a
second run of the same version, an added older run, and the same input twice give equal output.
Two dev runs of `silver-dev --report synop` for the same range check the MERGE; the results are
added as an amendment.

### 8. Dev check of the UTC hour

Once current and archive data overlap, this query on dev bronze compares temperature for the same
station and hour at offsets of -1, 0 and +1 hour, before precedence (silver keeps only the archive
row for an overlapping hour). A clear majority of equal pairs at offset 0 and few at ±1 confirms
the UTC reading; a majority at +1 would mean `GG` is one hour ahead of the API hour.

```sql
with current_rows as (
    select
        substr(r.id_stacji, 3) as station_id,
        to_timestamp(
            concat(r.data_pomiaru, ' ', lpad(r.godzina_pomiaru, 2, '0'), ':00:00+00:00'),
            'yyyy-MM-dd HH:mm:ssXXX'
        ) as observed_at_utc,
        cast(r.temperatura as decimal(4, 1)) as temperature_c
    from workspace.dev_bronze.imgw_synop
    lateral view explode(
        from_json(
            body,
            'array<struct<id_stacji: string, data_pomiaru: string, godzina_pomiaru: string, temperatura: string>>'
        )
    ) page as r
),

archive_lines as (
    select explode(split(body, '\r\n')) as line
    from workspace.dev_bronze.imgw_synop_archive
),

archive_rows as (
    select
        substr(c.nsp, 7) as station_id,
        to_timestamp(
            concat(c.rok, '-', c.mc, '-', c.dz, ' ', c.gg, ':00:00+00:00'),
            'yyyy-MM-dd HH:mm:ssXXX'
        ) as observed_at_utc,
        cast(c.temp as decimal(4, 1)) as temperature_c
    from (
        select from_csv(
            line,
            'nsp string, post string, rok string, mc string, dz string, gg string, c6 string, c7 string, c8 string, c9 string, c10 string, c11 string, c12 string, c13 string, c14 string, c15 string, c16 string, c17 string, c18 string, c19 string, c20 string, c21 string, c22 string, c23 string, c24 string, c25 string, c26 string, c27 string, c28 string, temp string, wtemp string'
        ) as c
        from archive_lines
        where line != ''
    )
    where coalesce(trim(c.wtemp), '') = ''
),

offsets as (
    select explode(array(-1, 0, 1)) as offset_hours
)

select
    o.offset_hours,
    count(*) as pairs,
    sum(case when a.temperature_c = c.temperature_c then 1 else 0 end) as equal_pairs,
    avg(abs(a.temperature_c - c.temperature_c)) as mean_abs_diff_c
from current_rows as c
cross join offsets as o
inner join archive_rows as a
    on
        a.station_id = c.station_id
        and a.observed_at_utc = c.observed_at_utc + make_interval(0, 0, 0, 0, o.offset_hours, 0, 0)
where c.temperature_c is not null and a.temperature_c is not null
group by o.offset_hours
order by o.offset_hours
```

`from_csv` in SQL runs in the default permissive mode and reads only the first 31 columns, which
is enough here. Several archive versions or current runs of the same hour each count as a pair;
that changes the counts, not which offset matches.

## Consequences

- If the UTC reading is wrong, every weather row is shifted against the PSE data (ADR 0005,
  Consequences). The query in Decision 8 checks it once both sources overlap: the current-hour
  data in bronze starts in November 2026, so the first overlap is `2026_11_s.zip`, published
  around the 5th working day of December (`Opis.txt`) and then loaded into bronze.
- When an archive file arrives, its rows replace the current rows of the same hours: `source`,
  `source_run_id` and possibly the values change. Hours only the API had stay `current`.
- A current-hour run is ordered by bronze load time, not by fetch time; two runs of the same hour
  loaded in one bronze run are decided by `run_id`.
- A temperature or wind speed with more than one decimal, an `NOG` other than one digit, or a
  status pattern not in Decision 3 fails the run until this ADR is amended. None has been seen
  (F7, F8).
- The station link through the last three digits rests on F9; a station whose numbers do not
  follow it fails the query rather than being mislabelled.
- No DAG runs `--report synop` yet: the transform CLI and `airflow/` are unchanged. Wiring it in
  is a separate issue.
- The MERGE, table creation and the reads run only on Databricks; the dev runs are the check.

## Amendments

### 2026-11-11: dev runs

Dev runs of `silver-dev` from this branch (Decision 7):

- The deploy from the branch changed 0 resources.
- Run 1, `--report synop` 2025-01-01..2026-11-11: 429661 new rows. Run 2,
  2026-10-01..2026-10-03: 0 new rows; `DESCRIBE HISTORY` version 2, the MERGE, inserted 0 and
  updated 0. Invariant 2 holds on dev.
- By source after run 1 (427243 + 2418 = 429661):

  | source | rows | stations | `observed_at_utc` | `temperature_c` | max `wind_speed_ms` |
  | --- | --- | --- | --- | --- | --- |
  | `archive` | 427243 | 59 | 2025-01-01T00 .. 2026-10-31T23 | -27.7 .. 39.4 | 36.0 |
  | `current` | 2418 | 62 | 2026-11-04T14 .. 2026-11-10T15 | -4.7 .. 10.8 | 17.0 |

- Archive: null `temperature_c` share 0.0000; `is_sky_obscured` true in 5182 rows. Every value
  fits `decimal(4,1)`.
- The two sources do not overlap yet (archive ends 2026-10-31T23, current starts
  2026-11-04T14), as expected in Consequences. The check of the UTC hour (Decision 8) is tracked
  in issue #93, to run after `2026_11_s.zip` is published and loaded into bronze.
- The 36.0 m/s maximum is station `510` ŚNIEŻKA (`source_station_code` `350150510`), a mountain
  summit station, at 2026-04-25T23:00 UTC, source `archive`. Plausible for a summit station; no
  data issue.

### 2026-11-11: scheduled in transform (#99)

The Consequence "No DAG runs `--report synop` yet" no longer holds: the `transform` DAG runs
`silver_weather` (`scheduled imgw synop <run_time> --layer silver`) after the bronze `synop` and
`synop_archive` tasks and before `gold`, over the previous and current UTC month (ADR 0013,
amendment 2026-11-11).

### 2026-12-29: UTC hour check (#93)

The query of Decision 8, run on local Spark over the dev raw files instead of dev bronze: the 96
current-hour runs from 2026-11-04T14 to 2026-11-14T10 and the archive file `2026_11_s.zip`
(`last_modified=20261228T082933Z`). 57 stations are in both sources.

| offset_hours | pairs | equal_pairs | mean_abs_diff_c |
| --- | --- | --- | --- |
| -1 | 5472 | 447 | 0.62379 |
| 0 | 5472 | 5472 | 0.00000 |
| 1 | 5472 | 466 | 0.58715 |

- Fact: `GG` and the API hour are the same clock. Every temperature pair is equal at offset 0.
  Wind speed is equal in 5471 of 5472 pairs; the exception is station `115` USTKA at
  2026-11-13T07, 9 m/s in the API and 10 m/s in the archive. On its own this does not show UTC,
  contrary to the wording of Decision 8.
- Fact: `GG` is not Warsaw civil time. In the archive files of 2026-03 and 2026-10, both DST days
  (2026-03-29 and 2026-10-25) have the 24 hours `00` to `23`, each with the same number of rows;
  civil time would have 23 and 25 hours. The API was compared only in November, in winter time.
- Inference: the clock is UTC, not a fixed UTC+1. In the archive files of 2026-03, 2026-10 and
  2026-11, `TMIN` and `TMAX` have values only at `06` and `18`, and the ground temperatures `TG05`
  to `TG100` only at `00`, `06`, `12` and `18`, the main standard times in UTC (F5). In UTC+1 they
  would fall at `01`, `07`, `13` and `19`.
- No IMGW page states the time zone (F3), so the inference rests on the WMO convention. The UTC
  reading of Decision 2 stays and no code changes.

## Sources

Checked 2026-11-11.

- https://danepubliczne.imgw.pl/data/dane_pomiarowo_obserwacyjne/dane_meteorologiczne/terminowe/synop/s_t_format.txt
  and `.../terminowe/synop/s_t_nagłówek.csv` (F1, F2)
- https://danepubliczne.imgw.pl/data/dane_pomiarowo_obserwacyjne/dane_meteorologiczne/Opis.txt
  and `.../UWAGA!.txt` (F2, F3)
- https://danepubliczne.imgw.pl/apiinfo (F3)
- https://danepubliczne.imgw.pl/data/dane_pomiarowo_obserwacyjne/Roczniki/Rocznik%20meteorologiczny/Rocznik%20Meteorologiczny%202025.pdf
  (F4)
- https://glossarystaging.ametsoc.net/wiki/Main_standard_time and
  https://glossarytest.ametsoc.net/wiki/Synoptic_station (F5)
- https://www.nodc.noaa.gov/archive/arc0021/0000907/1.1/data/0-data/HTML/WMO-CODE/WMO2700.HTM, a
  NOAA copy of WMO code table 2700 (F6)
- [tests/fixtures/README.md](../../tests/fixtures/README.md) and the fixtures in
  `tests/fixtures/imgw/` (F7, F8, F9)
