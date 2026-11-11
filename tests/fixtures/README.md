# Test fixtures

Raw API responses and archive files saved byte-for-byte with `curl -sS --globoff -o <file>`. Do not
reformat or edit them: pre-commit excludes `tests/fixtures/` from `trailing-whitespace` and
`end-of-file-fixer` for this reason. None of the PSE files end with a newline; the last byte of each
is `}`.

Statements below are observations from these responses unless marked **Inference**.

## PSE reports API (`pse/`)

### Files

All requests were plain `GET` without headers or authentication, all returned HTTP 200 with
`content-type: application/json; charset=utf-8`. Fetch times are UTC.

| file | bytes | rows | fetched | URL |
|---|---|---|---|---|
| `pse/rce-pln_2026-03-29.json` | 23829 | 92 | 2026-11-03T17:46:13Z | `https://api.raporty.pse.pl/api/rce-pln?$filter=business_date%20eq%20'2026-03-29'` |
| `pse/rce-pln_2026-04-05.json` | 24888 | 96 | 2026-11-03T17:47:27Z | `https://api.raporty.pse.pl/api/rce-pln?$filter=business_date%20eq%20'2026-04-05'` |
| `pse/rce-pln_2026-10-15.json` | 24903 | 96 | 2026-11-03T17:46:11Z | `https://api.raporty.pse.pl/api/rce-pln?$filter=business_date%20eq%20'2026-10-15'` |
| `pse/rce-pln_2026-10-25.json` | 25891 | 100 | 2026-11-03T17:46:12Z | `https://api.raporty.pse.pl/api/rce-pln?$filter=business_date%20eq%20'2026-10-25'` |
| `pse/his-wlk-cal_2026-03-29.json` | 46337 | 92 | 2026-11-03T17:46:17Z | `https://api.raporty.pse.pl/api/his-wlk-cal?$filter=business_date%20eq%20'2026-03-29'` |
| `pse/his-wlk-cal_2026-04-05.json` | 48177 | 96 | 2026-11-03T17:47:28Z | `https://api.raporty.pse.pl/api/his-wlk-cal?$filter=business_date%20eq%20'2026-04-05'` |
| `pse/his-wlk-cal_2026-10-15.json` | 48823 | 96 | 2026-11-03T17:46:15Z | `https://api.raporty.pse.pl/api/his-wlk-cal?$filter=business_date%20eq%20'2026-10-15'` |
| `pse/his-wlk-cal_2026-10-25.json` | 50763 | 100 | 2026-11-03T17:46:16Z | `https://api.raporty.pse.pl/api/his-wlk-cal?$filter=business_date%20eq%20'2026-10-25'` |
| `pse/rce-pln_2026-10-14_2026-10-15_page1.json` | 26195 | 100 | 2026-11-04T13:33:58Z | `https://api.raporty.pse.pl/api/rce-pln?$filter=business_date%20ge%20'2026-10-14'%20and%20business_date%20le%20'2026-10-15'` |
| `pse/rce-pln_2026-10-14_2026-10-15_page2.json` | 23867 | 92 | 2026-11-04T13:34:08Z | the `nextLink` of page 1, verbatim (see Response envelope and paging) |
| `pse/rce-pln_2024-09-15.json` | 25131 | 96 | 2026-11-07T16:55:27Z | `https://api.raporty.pse.pl/api/rce-pln?$filter=business_date%20eq%20'2024-09-15'` |

The two `_page` files are one paged range response, fetched about 10 s apart. The 2026-11-04
responses also carried `x-ms-correlation-id`, `x-azure-ref` and `x-cache: CONFIG_NOCACHE` headers
(not saved).

`rce-pln_2024-09-15.json` was fetched with the ingestion client (`fetch_business_date`, which also
ran the data contract and the completeness check) and its page body written unchanged.

Why these days:

- 2026-10-15: normal day (96 rows).
- 2024-09-15: normal day (96 rows) from the period when `publication_ts_utc` had 6 fraction
  digits (see `rce-pln` fields).
- 2026-10-25: autumn DST change, 25-hour day (100 rows).
- 2026-03-29: spring DST change, 23-hour day (92 rows).
- 2026-04-05 (Easter Sunday): negative RCE day. 43 of 96 periods are negative, between local
  periods `07:15 - 07:30` and `17:45 - 18:00`, minimum `-761.26`. It was found with the server-side
  filter `rce_pln lt 0` (see below). The per-day fixture also contains exactly 43 negative rows.
  Note: `rce-pln_2026-10-25.json` also contains negative prices (minimum `-11.26`).

### Response envelope and paging

- Body is a JSON object. Every single-day fixture has only the key `value`, an array of row
  objects, and no `nextLink`. Every single-day fixture is complete: one page.
- The API is paged at 100 rows. A range query (not saved as a fixture) for
  `rce-pln?$filter=business_date ge '2026-04-01' and business_date le '2026-08-31'` (expected 153
  days x 96 = 14688 rows, no DST change in range) returned exactly 100 rows covering only
  2026-04-01 and 2026-04-02, plus a top-level `nextLink`:
  `https://api.raporty.pse.pl/api/rce-pln?$filter=...&$after=<base64>`.
  The `$after` value base64-decodes to
  `[{"EntityName":"rce-pln","FieldName":"dtime_utc","FieldValue":"2026-04-01 23:00:00","Direction":0}]`.
- Saved paged response, `rce-pln_2026-10-14_2026-10-15_page{1,2}.json` (2 days x 96 = 192 rows):
  - Page 1 has the keys `value` and `nextLink`, in that order: 100 rows, `dtime_utc`
    `2026-10-13 22:15:00` to `2026-10-14 23:00:00`. That is all 96 rows of 2026-10-14 and the first
    4 rows of 2026-10-15, so a page boundary does not follow `business_date`.
  - Page 1 `nextLink`:
    `https://api.raporty.pse.pl/api/rce-pln?$filter=business_date%20ge%20%272026-10-14%27%20and%20business_date%20le%20%272026-10-15%27&$after=W3siRW50aXR5TmFtZSI6InJjZS1wbG4iLCJGaWVsZE5hbWUiOiJkdGltZV91dGMiLCJGaWVsZFZhbHVlIjoiMjAyNi0xMC0xNCAyMzowMDowMCIsIkRpcmVjdGlvbiI6MH1d`.
    It is absolute, on the same host, and repeats the filter with the quotes percent-encoded as
    `%27`, while the request used literal `'`. The `$after` value base64-decodes to
    `[{"EntityName":"rce-pln","FieldName":"dtime_utc","FieldValue":"2026-10-14 23:00:00","Direction":0}]`,
    the `dtime_utc` of the last row on page 1.
  - Page 2 has only the key `value`: 92 rows, `2026-10-14 23:15:00` to `2026-10-15 22:00:00`. No
    `nextLink` key marks the last page; `nextLink: null` was not seen.
  - Across both pages: 96 rows per `business_date`, no duplicate `dtime_utc`, sorted by
    `dtime_utc`. The 2026-10-15 rows are identical to the values in `rce-pln_2026-10-15.json`,
    fetched the day before.
- The OpenAPI spec (see Documentation) documents `$first` as "the number of items to return.
  Default is 100." and `$after` as "an opaque string that specifies the cursor position". It
  declares the response as `{"value": [...], "nextLink": string}`.
- A 25-hour day has exactly 100 rows, which equals the default page size. The 2026-10-25 responses
  have no `nextLink`, so they are complete, but this is an edge case for any paging logic.
- No paging-related HTTP headers were present, in the single-day or the paged responses.
- `$filter` supports `eq`, `ge`, `le`, `lt` and `and` (all observed working). Other operators were
  not tested.

### `rce-pln` fields

The same in all four files; no nulls observed.

| field | JSON type | example (2026-10-15, first row) |
|---|---|---|
| `dtime` | string | `"2026-10-15 00:15:00"` |
| `period` | string | `"00:00 - 00:15"` |
| `rce_pln` | number | `816.59000` |
| `dtime_utc` | string | `"2026-10-14 22:15:00"` |
| `period_utc` | string | `"22:00 - 22:15"` |
| `business_date` | string | `"2026-10-15"` |
| `publication_ts` | string | `"2026-10-14 13:43:14.140"` |
| `publication_ts_utc` | string | `"2026-10-14 11:43:14.140"` |

- `rce_pln` is serialised with 5 decimal places and can be negative.
- `publication_ts` has a single value per file, and it falls on the day before `business_date`
  (for example `2026-10-14 13:43:14.140` for 2026-10-15).
- In `rce-pln_2024-09-15.json`, `publication_ts_utc` has 6 fraction digits
  (`"2024-09-14 12:03:15.483000"`) while `publication_ts` has 3 (`"2024-09-14 14:03:15.483"`).
  `dtime_utc` has no fraction, as in the 2026 files. The field order and the other formats are
  the same as in the 2026 files; the minimum `rce_pln` is `-1.77000`.

### `his-wlk-cal` fields

Granularity is 15 minutes, the same as `rce-pln`, and it also has `dtime_utc` and `period_utc`.
Row and period layout are identical to `rce-pln` for the same day.

| field | JSON type observed | nulls observed |
|---|---|---|
| `jg` | number | |
| `pv` | number | |
| `wi` | number | |
| `jga` | null | every row, every file |
| `jgm` | number | |
| `jgo` | null | every row, every file (the OpenAPI spec types it as `string`) |
| `jgm1` | number | |
| `jgm2` | number | |
| `jgw1` | number | |
| `jgw2` | number | |
| `jgz1` | null | every row, every file |
| `jgz2` | number or null | null in every row on 2026-03-29 and 2026-04-05; number on 2026-10-15 and 2026-10-25 |
| `jgz3` | null | every row, every file |
| `dtime` | string | |
| `jnwrb` | number | |
| `swm_p` | number | |
| `demand` | number | |
| `period` | string | |
| `swm_np` | number | |
| `dtime_utc` | string | |
| `period_utc` | string | |
| `business_date` | string | |
| `publication_ts` | string | |
| `publication_ts_utc` | string | |

- Numbers are serialised with 5 decimal places.
- Keys in each row appear in the order of the table above, which differs from the OpenAPI spec order.
- `jgm` is always `<= 0` (ranges `-1400.789 .. 0`, `-1074.553 .. -2.377`, `-810.66 .. 0`,
  `-850.78 .. -3.597`).
- `swm_p` takes both signs.
- `publication_ts` has a single value per file, and it falls on the day after `business_date` at
  about 02:52 local time (for example `2026-10-16 02:52:06.103` for 2026-10-15).

### Timestamps and periods

- No timestamp string contains a timezone offset or `Z`. Formats are `YYYY-MM-DD HH:MM:SS` (`dtime`,
  `dtime_utc`) and `YYYY-MM-DD HH:MM:SS.fff` (`publication_ts`, `publication_ts_utc`), except
  `publication_ts_utc` in `rce-pln_2024-09-15.json`, which is `YYYY-MM-DD HH:MM:SS.ffffff`.
- `dtime` and `dtime_utc` mark the end of the period: the first row of a day has `dtime`
  `... 00:15:00` and `period` `"00:00 - 00:15"`.
- The last period of every day is labelled `"23:45 - 24:00"` and its `dtime` is `00:00:00` of the
  next calendar day (for example `"2026-10-16 00:00:00"` with `business_date` `"2026-10-15"`).
- `period_utc` also uses `24:00`: on 2026-10-25 the row with `dtime_utc` `"2026-10-25 00:00:00"`
  has `period_utc` `"23:45 - 24:00"`.
- In every file, `dtime_utc` increases in steps of exactly 900 s with no gaps or duplicates, and
  rows are sorted by `dtime_utc`.
- First and last `dtime_utc` per file:
  - 2026-04-05 and 2026-10-15: `D-1 22:15` to `D 22:00`.
  - 2026-03-29: `2026-03-28 23:15` to `2026-03-29 22:00`.
  - 2026-10-25: `2026-10-24 22:15` to `2026-10-25 23:00`.

  No fixture lies entirely in winter time.
- The difference `dtime - dtime_utc` is 2 h on 2026-04-05 and 2026-10-15, and 1 h at the start of
  2026-03-29 and at the end of 2026-10-25.
- **Inference:** `dtime` and `business_date` are Polish local time (Europe/Warsaw). This is
  consistent with every offset seen, but no response states a timezone.

### DST days

Both reports show the same pattern on each DST day.

**2026-03-29 (23 hours, 92 rows).** The local hour 02:00-03:00 does not exist.

| dtime | period | dtime_utc | period_utc |
|---|---|---|---|
| `2026-03-29 01:45:00` | `01:30 - 01:45` | `2026-03-29 00:45:00` | `00:30 - 00:45` |
| `2026-03-29 03:00:00` | `01:45 - 02:00` | `2026-03-29 01:00:00` | `00:45 - 01:00` |
| `2026-03-29 03:15:00` | `02:00 - 03:15` | `2026-03-29 01:15:00` | `01:00 - 01:15` |
| `2026-03-29 03:30:00` | `03:15 - 03:30` | `2026-03-29 01:30:00` | `01:15 - 01:30` |

**2026-10-25 (25 hours, 100 rows).** The repeated local hour is labelled with an `a` suffix inside
the time string.

| dtime | period | dtime_utc | period_utc |
|---|---|---|---|
| `2026-10-25 03:00:00` | `02:45 - 03:00` | `2026-10-25 01:00:00` | `00:45 - 01:00` |
| `2026-10-25 02a:15:00` | `03:00 - 02a:15` | `2026-10-25 01:15:00` | `01:00 - 01:15` |
| `2026-10-25 02a:30:00` | `02a:15 - 02a:30` | `2026-10-25 01:30:00` | `01:15 - 01:30` |
| `2026-10-25 02a:45:00` | `02a:30 - 02a:45` | `2026-10-25 01:45:00` | `01:30 - 01:45` |
| `2026-10-25 03a:00:00` | `02a:45 - 03a:00` | `2026-10-25 02:00:00` | `01:45 - 02:00` |
| `2026-10-25 03:15:00` | `03a:00 - 03:15` | `2026-10-25 02:15:00` | `02:00 - 02:15` |

Observations:

- On 2026-10-25, 4 `dtime` values and 5 `period` values contain `a` (`02a:15:00`, `03a:00:00`, ...).
  They are not valid timestamps.
- `period` labels on DST days are inconsistent with `dtime`:
  - On 2026-03-29, the period ending at `dtime` 03:00 is labelled `01:45 - 02:00`, and the next one
    is labelled `02:00 - 03:15`.
  - On 2026-10-25, the first repeated period is labelled `03:00 - 02a:15`.
- `dtime_utc` and `period_utc` are regular on DST days.
- Within each file, `period` and `dtime` are still unique per `business_date`, but only because of
  the `a` suffix.
- **Inference:** `dtime_utc` is the only field that can safely be parsed into a timestamp on every
  day. `dtime`, `period` and `period_utc` should not be parsed as times.

### Duplicates

Checked in all 8 fixtures:

- 0 duplicate (`business_date`, `period`) pairs.
- 0 duplicate `dtime_utc` values.
- 0 duplicate `dtime` values.
- Each file has exactly one distinct `publication_ts`.

No republication was visible in these responses. **Inference:** whether the API ever returns
several publications for the same period is unknown; these samples cannot show it.

### Documentation and units

- The API site `https://api.raporty.pse.pl/` is a JavaScript app. It loads an OpenAPI 3.0.1 spec
  from `https://api.raporty.pse.pl/api/openapi` (fetched 2026-11-03T17:48:28Z, not saved), titled
  "Data API builder - REST Endpoint", version `2.1.5`.
- The spec lists `/rce-pln`, `/rce-pln/dtime_utc/{dtime_utc}`, `/his-wlk-cal` and
  `/his-wlk-cal/dtime_utc/{dtime_utc}`, plus query parameters `$select`, `$filter`, `$orderby`,
  `$first` and `$after`. It has field names and types only: no descriptions and no units.
- The site's JavaScript bundle (`https://api.raporty.pse.pl/assets/index-D9OvjZ5P.js` on
  2026-11-03) contains UI labels. These are not formal documentation:
  - `rce_pln`: "market price of electricity". The bundle has `{key:"rce_pln",unit:"PLN/MWh"}` and a
    chart axis titled `PLN/MWh`. The same bundle also labels it "Market price of energy [PLN]".
  - `his-wlk-cal`:
    - `demand`: "ZKSE power demand"
    - `pv`: "Total generation of photovoltaic sources"
    - `wi`: "Total generation of Wind Sources"
    - `jgm`: "Total JGm charging power"
    - `swm_p` / `swm_np`: domestic balance of cross-border exchange, parallel / non-parallel
    - `jnwrb`: "Total generation of generating units not actively participating in the Balancing
      Market"
    - `jg`, `jgw1/2`, `jgm1/2`, `jgz1/2/3`, `jga`, `jgo`: generation or demand of scheduling unit
      groups

    No units are given for any `his-wlk-cal` field.
- **Inference:** `rce_pln` is PLN/MWh. This is based on the PSE UI bundle, not on a formal spec.
- **Inference:** `his-wlk-cal` values are average power in MW per 15-minute period. This is based on
  the labels saying "power" and on value ranges such as `pv` up to `9500.219`, but no PSE source
  seen states it.
- **Inference:** `jgm` is negative because it is the charging power of storage units.
- **Inference:** `swm_p` is negative for net export.
- No other official field documentation was found in a web search.

## IMGW public data (`imgw/`)

The files in imgw/ are IMGW-PIB data. Źródłem pochodzenia danych jest Instytut Meteorologii i
Gospodarki Wodnej – Państwowy Instytut Badawczy. See Terms of use below.

### Files

All requests were plain `GET` without headers or authentication and returned HTTP 200. Fetch times
are UTC.

| file | bytes | rows | fetched | URL |
|---|---|---|---|---|
| `imgw/synop_2026-11-03.json` | 14183 | 62 | 2026-11-03T18:04:41Z | `https://danepubliczne.imgw.pl/api/data/synop` |
| `imgw/synop-station-12295_2026-11-03.json` | 231 | 1 | 2026-11-03T18:04:42Z | `https://danepubliczne.imgw.pl/api/data/synop/id/12295` |
| `imgw/terminowe-synop-2025-295_2026-11-03.zip` | 338453 | 8759 | 2026-11-03T18:06:05Z | `https://danepubliczne.imgw.pl/data/dane_pomiarowo_obserwacyjne/dane_meteorologiczne/terminowe/synop/2025/2025_295_s.zip` |
| `imgw/terminowe-synop-2026-02_2026-11-04.zip` | 1407644 | 38303 | 2026-11-04T20:34:04Z | `https://danepubliczne.imgw.pl/data/dane_pomiarowo_obserwacyjne/dane_meteorologiczne/terminowe/synop/2026/2026_02_s.zip` |

- Both JSON responses: `content-type: application/json; charset=utf-8`. The all-stations file ends
  with `]`, the per-station file with `}`; neither ends with a newline.
- The zip: `content-type: application/zip`, `last-modified: Tue, 17 Feb 2026 07:52:42 GMT`. It
  contains one file, `s_t_295_2025.csv` (3291236 bytes), which ends with `\r\n`. SHA-256
  `6a0826dc55b4b9d6388a90e82e1f29e62803080689ca06d93bb8b7d4355ca558`. A `GET` on 2026-11-04 at
  20:10:08Z returned the same bytes and the same `last-modified`, with
  `etag: "52a15-64b005b2ca680"` and `content-length: 338453`.
- The monthly zip `terminowe-synop-2026-02_2026-11-04.zip` is the smallest of the 2026 monthly
  files (`HEAD` of `2026_01` to `2026_09` on 2026-11-04: 1407644 to 1688965 bytes). Response
  headers: `last-modified: Tue, 31 Mar 2026 06:41:59 GMT`, `etag: "157a9c-64e4c439b5bc0"`,
  `content-length: 1407644`, `content-type: application/zip`. SHA-256
  `2260f4a13dbd800b337cd13e3a7834dd0f2c2b9fe3e22bc8893eb197a17ae319`. It contains one file,
  `s_t_02_2026.csv` (14432725 bytes), which ends with `\r\n`: 38303 rows, 57 station codes, `ROK`
  `2026` and `MC` `02` in every row, and 107 fields in every row with a quote-aware parser.
- All three files are station Białystok: API `id_stacji` `12295`, archive station code `353230295`,
  archive file number `295`. The station list `wykaz_stacji.csv` (see Archive) maps
  `"353230295","BIAŁYSTOK","  295"`. **Inference:** the API `id_stacji` is the WMO index (`12` +
  the 3-digit code); no IMGW document seen states this.

### API endpoints

Documented at `https://danepubliczne.imgw.pl/apiinfo` (fetched 2026-11-03, not saved):

- `https://danepubliczne.imgw.pl/api/data/synop`: current data from all synoptic stations.
- `.../synop/id/{id}` (example `12500`) and `.../synop/station/{name}` (example `jeleniagora`).
- A `/format/{xml|csv|html}` suffix on any of the above; JSON is the default.
- The page documents no date, time or history parameters for any endpoint. Undocumented
  parameters were not tried. Historical data is published separately as files (see Archive).

### Response shape

- All stations: a top-level JSON array of objects, no envelope, no paging.
- Per station: a single JSON object, not an array of one. It is identical to the matching element
  of the all-stations response, apart from JSON escaping (both use `\u` escapes; values are equal).
- The bodies are pure ASCII. Polish characters are escaped, for example `"Białystok"`.
- Every element has the same 10 keys in the same order:

| field | JSON type | nulls | example (Białystok) | range across 62 stations |
|---|---|---|---|---|
| `id_stacji` | string | | `"12295"` | 62 distinct values |
| `stacja` | string | | `"Białystok"` | |
| `data_pomiaru` | string | | `"2026-11-03"` | one value |
| `godzina_pomiaru` | string | | `"17"` | one value |
| `temperatura` | string | | `"7.2"` | `-5.5 .. 10.3` |
| `predkosc_wiatru` | string | | `"1"` | `1 .. 18` |
| `kierunek_wiatru` | string | | `"300"` | `10 .. 360` |
| `wilgotnosc_wzgledna` | string | | `"95.9"` | `66.6 .. 98.0` |
| `suma_opadu` | string | | `"0"` | `0 .. 1.8` |
| `cisnienie` | string or null | 3 | `"1029.3"` | `1028.6 .. 1034.3` |

- Every value is a JSON string, numbers included. Number strings have a variable number of decimal
  places (`"0"`, `"0.01"`, `"98.0"`).
- All 62 stations have the same `data_pomiaru` (`2026-11-03`) and `godzina_pomiaru` (`17`).
- `godzina_pomiaru` is an hour only. There is no minute, timestamp, offset or timezone field.
- The API documentation gives no units. **Inference:** units match the archive (°C, m/s, degrees,
  %, mm, hPa), based on the value ranges and the archive format description.
- **Inference:** `cisnienie` is sea-level pressure (archive `PPPM`). The values (~1030 hPa) are
  too high for station-level pressure at Białystok. The station page does not say.

### Missing values in the API

- The only representation seen is JSON `null`: `cisnienie` at `12650` Kasprowy Wierch, `12510`
  Śnieżka and `12625` Zakopane. These are three mountain stations.
- No empty strings or sentinel numbers were seen. Every other field is present at every station.
- **Inference:** pressure is null because sea-level pressure is not reduced for high-altitude
  stations. This sample cannot show whether other fields can be null, or whether a station can be
  missing from the array.

### Timezone of measurement times

- No IMGW page or file seen states a timezone for the API or the archive. Checked: `/apiinfo`,
  `Opis.txt` and `s_t_format.txt`.
- The only explicit statement is about sunshine duration (`USLN`), which is recorded in "local
  solar time" (`miejscowy czas słoneczny`). The format description says so for that field alone.
- **Inference:** API `godzina_pomiaru` and archive `GG` are UTC. Evidence:
  - API: at 18:04:41Z (19:04 in Warsaw, CET) the newest hour was `17`. That is 1 h old if UTC,
    3 h old if Warsaw time.
  - Archive, 2025 Białystok: 2025-03-30 and 2025-10-26 (DST changes) each have exactly the 24 hours
    `00`..`23`, with no gap and no repeat. Europe/Warsaw civil time would have 23 and 25 hours.
  - Archive: 12-hour extremes (`TMAX`, `TMIN`) appear only at hours `06` and `18`. 6-hour
    precipitation (`WO6G`) appears only at `00`, `06`, `12`, `18`. This matches the WMO
    convention that synoptic observations are made at main standard times 00, 06, 12 and 18 UTC.
  - The explicit "local solar time" note for `USLN` implies the other fields use a different time
    base.

  The DST evidence rules out Warsaw civil time. It does not on its own rule out a fixed UTC+1;
  the API latency and the WMO hours point to UTC.

### Archive (historical synoptic data)

Root: `https://danepubliczne.imgw.pl/data/dane_pomiarowo_obserwacyjne/dane_meteorologiczne/`.
The directory has an Apache listing. Documentation in that directory, fetched 2026-11-03, not saved:

| file | content |
|---|---|
| `Opis.txt` | directory description, file grouping, publication schedule, status codes |
| `UWAGA!.txt` | known gaps and a change in how missing values are written |
| `terminowe/synop/s_t_format.txt` | column list with units and coded values |
| `terminowe/synop/s_t_nagłówek.csv` | one line of 107 column names (ASCII) |
| `wykaz_stacji.csv` | station code, name, 3-5 character code |
| `lista_zmian.txt` | dated log of new and replaced files |

URL structure for hourly ("terminowe") synoptic data, `.../terminowe/synop/`:

| period | directory | file | grouping | example size |
|---|---|---|---|---|
| current year | `2026/` | `2026_MM_s.zip` | all stations, one month | 1.3M-1.6M |
| 2001 .. previous year | `YYYY/` | `YYYY_NNN_s.zip` | one station, one year | 2025: 72K-371K |
| 1966 .. 2000 | `YYYY_YYYY/` (5-year) | `YYYY_YYYY_NNN_s.zip` | one station, five years | 469K-533K |

- `NNN` is the 3-digit station number. 2025 has 59 station files, 2026 has 9 monthly files
  (`01`..`09`), and `1966_1970` has 60 station files.
- The earliest directory is `1966_1970`. `Opis.txt` notes that before 1994 not all 24 hours exist
  for synoptic stations, and that psychrometric data for non-main hours before 1994 are of doubtful
  quality.
- Granularity: one row per station per hour (`GG` `00`..`23`). The 2025 Białystok file has 8759 rows,
  365 x 24 - 1; the missing row is 2025-07-28 hour `19`.
- **Inference:** when a year closes, its monthly all-station files are replaced by per-station
  yearly files. The 2025 directory now holds only per-station files, dated 2026-02-17. An ingestion
  design must handle both layouts and the switch.

### Archive file format

- One CSV per zip, no header row. `s_t_nagłówek.csv` supplies the 107 column names. Field
  separator `,`, decimal separator `.`, line ending CRLF (stated in `Opis.txt` and observed).
- Quoting is inconsistent:
  - Codes, IDs, dates and status fields are quoted (`"353230295"`, `"2025"`, `"8"`).
  - Numbers and the station name are not (`BIAŁYSTOK`, `0.6`).
  - Free-text cloud fields are space-padded to a fixed width, sometimes quoted
    (`"Cu med, Cu fra          ..."`) and sometimes not (`Cu med          ...`).
  - Quoted text contains commas, so 803 of 8759 rows give 108 or 109 fields on a naive comma split.
    A quote-aware CSV parser is required.
- Each measured field `X` has a status column `WX`. `Opis.txt` and `s_t_format.txt` define status
  `" "` as a value, `8` as no measurement and `9` as no phenomenon.
- Units are in `s_t_format.txt`, for example `TEMP` °C, `FWR` m/s, `KRWR` °, `WLGW` %, `PPPS` and
  `PPPM` hPa, `WO6G` mm.
- Coded values from `s_t_format.txt`:
  - `KRWR` `999` is variable wind.
  - `PKSN` (snow depth) `997` is < 0.5 cm, `998` is discontinuous, `999` is impossible to measure.

### Archive text encoding

- None of the archive text files are valid UTF-8.
- `Opis.txt`, `UWAGA!.txt`, `s_t_format.txt`, `wykaz_stacji.csv` and `lista_zmian.txt` contain
  bytes `0x9c`, `0x9f`, `0xb9`, `0x8c`, `0x8f` and `0xa5`. These decode to correct Polish words as
  Windows-1250 (`ś`, `ź`, `ą`, `Ś`, `Ź`, `Ą`). In ISO-8859-2 they are control characters or other
  letters. These files are Windows-1250.
- The 2025 Białystok CSV contains only one non-ASCII byte value, `0xa3` (`Ł` in `BIAŁYSTOK`). That
  byte is `Ł` in both Windows-1250 and ISO-8859-2, so this file alone cannot decide between them.
- The 2026-02 monthly CSV also contains `0x8c`, `0x8f` and `0x9c`, which are `Ś`, `Ź` and `ś` in
  Windows-1250 and control characters in ISO-8859-2. **Inference:** the data CSVs are
  Windows-1250 like the rest of the directory; the monthly file supports this, and no file seen
  contradicts it.
- The API returns ASCII JSON with `\u` escapes, so it has no encoding issue.

### Missing values in the archive

Counted over the value/status pairs of the 7956 Białystok 2025 rows that split cleanly into 107
fields:

| value | status | count | meaning per `Opis.txt` |
|---|---|---|---|
| empty | `"8"` | 166691 | no measurement |
| empty | `"9"` | 23265 | no phenomenon |
| present | empty | 152152 | measured value |

- A value never appears together with status `8` or `9`.
- Other representations:
  - Coded values in the value field: `PKSN` `997` (9 rows), `998` (9 rows). `KRWR` `999` was not
    seen; `KRWR` `0` appears in 521 rows, and the documentation does not explain it.
  - A whole missing row (2025-07-28 `19`).
  - Fields without a status column (text fields, `HTXT`, `CHLT`, ...) are just empty.
- `UWAGA!.txt` states that the format changed: missing values used to be written `,0,"8",` and
  `,0,"9",` (zero plus status) and are now `,,"8",` and `,,"9",`; empty text used to be `,"",` and
  is now `,,`. It gives no date for the change. **Inference:** older files may still use the zero
  form, so a `0` with status `8` or `9` must be read as missing, not as zero. Only the 2025 file was
  checked.

### Publication delay and revisions

- `Opis.txt`: synoptic data are published "around the 5th working day after the end of the month".
- `lista_zmian.txt` (entries 844-852) lists `terminowe/synop/2026/2026_09_s.zip` on 2026-10-06 (the
  4th working day of October), then again on 2026-10-16, 2026-10-23 and 2026-10-30. The directory
  listing shows `2026_09_s.zip` modified 2026-10-30 09:17.
- On 2026-11-03 the newest available month is 2026-09. There is no `2026_10_s.zip` yet.
- Listing times for 2026 monthly files range from 2026-02-27 (January) to 2026-10-30 (September).
  These are last-replacement times, not first-publication times.
- `Opis.txt`: data are verified, but corrections are possible, especially for the current year. A
  corrected file replaces the old one under the same name and is logged in `lista_zmian.txt`.
- **Inference:** an archive URL is not immutable. Re-downloading the same URL can return different
  content, so raw ingestion must store each download separately (for example keyed by fetch time or
  `last-modified`), not overwrite.

### Terms of use

Source: "Regulamin udostępniania danych IMGW-PIB" on `https://danepubliczne.imgw.pl/apiinfo`
(fetched 2026-11-03). Quotes are verbatim Polish; the translations are mine.

- § 5 ust. 1 (paraphrased): free data may be used for private purposes, and high-value data for
  any purpose.
- § 5 attribution, mandatory:
  "Źródłem pochodzenia danych jest Instytut Meteorologii i Gospodarki Wodnej – Państwowy Instytut
  Badawczy" ("The source of the data is the Institute of Meteorology and Water Management – National
  Research Institute").
- § 5, if the data are processed, additionally:
  "Dane Instytutu Meteorologii i Gospodarki Wodnej – Państwowego Instytutu Badawczego zostały
  przetworzone" ("IMGW-PIB data have been processed").
- Missing attribution can lead to liability, including criminal liability (§ 5).
- § 3 and § 5: use "for business activity" (`cel działalności gospodarczej`, including publication
  on websites with advertising) requires a paid agreement, unless the data are "high-value data"
  under Commission Implementing Regulation (EU) 2023/138. Using free data for those purposes is
  described as fraud under art. 286 of the Criminal Code.
- `cel prywatny` (private purpose) is defined as private, non-profit use, including master's and
  doctoral theses.
- **High-value data, resolved 2026-11-11 (our inference):** Commission Implementing Regulation
  (EU) 2023/138 (https://eur-lex.europa.eu/eli/reg_impl/2023/138/oj) lists among the
  meteorological high-value datasets "Observations data measured by weather stations" and
  "Climate data: validated observations" (category names as listed on
  https://data.europa.eu/en/hvd-dashboard, checked 2026-11-11), and refers to the Creative Commons
  4.0 licence suite for their reuse: recital 12 of the Regulation (OJ L 19, 20.1.2023, p. 43;
  ELI https://eur-lex.europa.eu/eli/reg_impl/2023/138/oj) reads "It is therefore necessary to
  refer in this Implementing Regulation to the most recent version of the CC licence suite,
  namely CC 4.0." The text was read through the mirror https://eu.vlex.com/vid/924508740, which
  reproduces it. The current-hour `synop` API returns station observations,
  and the `terminowe/synop` archive holds validated climate observations, so this project treats
  both as high-value data. IMGW does not label its datasets as high-value on
  danepubliczne.imgw.pl; the mapping is our inference from the Annex, not an IMGW statement.
  § 5 ust. 1 allows high-value data to be used "w każdym celu" (for any purpose), with the
  attribution of § 5 ust. 3 and, for processed data, § 5 ust. 4 quoted above.
