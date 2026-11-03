# Test fixtures

Raw API responses saved byte-for-byte with `curl -sS --globoff -o <file>`. Do not reformat or edit
them: pre-commit excludes `tests/fixtures/` from `trailing-whitespace` and `end-of-file-fixer` for this
reason. None of the files end with a newline; the last byte of each is `}`.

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

Why these days:

- 2026-10-15: normal day (96 rows).
- 2026-10-25: autumn DST change, 25-hour day (100 rows).
- 2026-03-29: spring DST change, 23-hour day (92 rows).
- 2026-04-05 (Easter Sunday): negative RCE day. 43 of 96 periods are negative, between local
  periods `07:15 - 07:30` and `17:45 - 18:00`, minimum `-761.26`. It was found with the server-side
  filter `rce_pln lt 0` (see below). The per-day fixture also contains exactly 43 negative rows.
  Note: `rce-pln_2026-10-25.json` also contains negative prices (minimum `-11.26`).

### Response envelope and paging

- Body is a JSON object. Every fixture has only the key `value`, an array of row objects, and no
  `nextLink`. Every fixture is complete: one page.
- The API is paged at 100 rows. A range query (not saved as a fixture) for
  `rce-pln?$filter=business_date ge '2026-04-01' and business_date le '2026-08-31'` (expected 153
  days x 96 = 14688 rows, no DST change in range) returned exactly 100 rows covering only
  2026-04-01 and 2026-04-02, plus a top-level `nextLink`:
  `https://api.raporty.pse.pl/api/rce-pln?$filter=...&$after=<base64>`.
  The `$after` value base64-decodes to
  `[{"EntityName":"rce-pln","FieldName":"dtime_utc","FieldValue":"2026-04-01 23:00:00","Direction":0}]`.
- The OpenAPI spec (see Documentation) documents `$first` as "the number of items to return.
  Default is 100." and `$after` as "an opaque string that specifies the cursor position". It
  declares the response as `{"value": [...], "nextLink": string}`.
- A 25-hour day has exactly 100 rows, which equals the default page size. The 2026-10-25 responses
  have no `nextLink`, so they are complete, but this is an edge case for any paging logic.
- No paging-related HTTP headers were present.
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
  `dtime_utc`) and `YYYY-MM-DD HH:MM:SS.fff` (`publication_ts`, `publication_ts_utc`).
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
