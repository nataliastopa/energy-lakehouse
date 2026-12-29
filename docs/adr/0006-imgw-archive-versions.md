# 0006. IMGW archive files: selection, versions and validation

## Status

Accepted (amended 2026-12-29). ADR 0025 replaces the backfill DAG planned for station-year files.

## Date

2026-11-04

## Context

Issue #33: store IMGW hourly synoptic archive files ("terminowe/synop") in the landing volume,
keeping every published version. ADR 0003 makes the archive the only source of weather history,
because current-hour API snapshots cannot be fetched again.

### Facts

From [tests/fixtures/README.md](../../tests/fixtures/README.md) (fetched 2026-11-03):

- F1. Layout under `.../terminowe/synop/`: the current year is `YYYY/YYYY_MM_s.zip`, all stations,
  one month; 2001 to the previous year is `YYYY/YYYY_NNN_s.zip`, one station, one year; 1966 to 2000
  are five-year per-station files.
- F2. `Opis.txt`: a corrected file replaces the old one under the same name and is logged in
  `lista_zmian.txt`. Monthly data are published "around the 5th working day after the end of the
  month". `terminowe/synop/2026/2026_09_s.zip` is logged on 2026-10-06, 10-16, 10-23 and 10-30.
- F3. Each zip holds one CSV without a header row; `s_t_nagłówek.csv` gives 107 column names. A
  quote-aware CSV parser is needed: 803 of the 8759 fixture rows split into 108 or 109 fields on
  plain commas.
- F4. The documentation files are Windows-1250. The 2025 Białystok CSV has only one non-ASCII byte
  value (`0xa3`), which cannot tell Windows-1250 from ISO-8859-2.
- F5. Hours can be missing: the 2025 Białystok file has 8759 rows, not 8760.
- F6. Missing values have been written in two forms (`UWAGA!.txt`), and `0` with status `8` or `9`
  means missing in the older form.

Observed in this design, 2026-11-04 between 20:09:44Z and 20:10:35Z, with `curl`, one request per
second (responses not saved, except where noted):

- F7. `HEAD` and `GET` on `2026/2026_09_s.zip`, `2026/2026_01_s.zip` and `2025/2025_295_s.zip`
  returned HTTP 200 with `last-modified`, `etag`, `content-length`, `accept-ranges: bytes` and
  `content-type: application/zip`. `GET` headers were identical to `HEAD` headers. Server:
  `Apache/2.4.6 (CentOS)`.

  | file | last-modified | etag | content-length |
  |---|---|---|---|
  | `2026_09_s.zip` | `Fri, 30 Oct 2026 08:17:07 GMT` | `"1916fb-65f0a6c0766c0"` | 1644283 |
  | `2026_01_s.zip` | `Fri, 27 Feb 2026 06:59:09 GMT` | `"16ef12-64bc8c613e940"` | 1502994 |
  | `2025_295_s.zip` | `Tue, 17 Feb 2026 07:52:42 GMT` | `"52a15-64b005b2ca680"` | 338453 |

- F8. In all three, the ETag is `hex(content-length)-hex(mtime in microseconds)`, and the mtime
  equals `last-modified` with zero microseconds. The ETag carries no information beyond
  `last-modified` and `content-length`; it is not a content hash.
- F9. `2025_295_s.zip` today is byte-identical (SHA-256 `6a0826dc…5ca558`) to the fixture fetched
  2026-11-03, with the same `last-modified`.
- F10. A `GET` with `If-None-Match: "52a15-64b005b2ca680"` and one with
  `If-Modified-Since: Tue, 17 Feb 2026 07:52:42 GMT` both returned `304` with an empty body.
- F11. `HEAD 2026/2026_10_s.zip` returned `404` with `content-type: text/html` (no October file
  yet).
- F12. The directory listing (`GET 2026/`) is Apache HTML, `content-type:
  text/html;charset=ISO-8859-1`, without `last-modified` or `etag`. It shows times to the minute
  and rounded sizes (`1.6M`). Its times are one hour later than `last-modified`
  (`2026-10-30 09:17` against `08:17:07 GMT`), so they are local time, CET on these dates.
- F13. `2026_09_s.zip` (downloaded, not saved as a fixture) holds one member, `s_t_09_2026.csv`,
  15979338 bytes; `2025_295_s.zip` holds one member, `s_t_295_2025.csv`. `zipfile.testzip()`
  passes on both. With Python's `csv` module, every row of both files has exactly 107 fields
  (42280 and 8759 rows). The monthly file has 59 station codes (`NSP`, 9 digits), `ROK` `2026` and
  `MC` `09` in every row; the yearly file has one station and the 12 months of 2025. Lines end with
  CRLF.
- F14. The monthly file contains the bytes `0x8c`, `0x8f` and `0x9c`. They are `Ś`, `Ź` and `ś` in
  Windows-1250 and control characters in ISO-8859-2. Python's `cp1250` codec rejects only `0x81`,
  `0x83`, `0x88`, `0x90` and `0x98`.
- F15. The last three digits of the 59 `NSP` codes in `2026_09_s.zip` match 58 of the 59 file
  numbers in `2025/`: `213` appears only in 2026-09, `345` only in 2025. The station set changes
  between years.
- F16. `lista_zmian.txt` (`last-modified: Fri, 30 Oct 2026 08:19:31 GMT`) logs replacements of
  `terminowe/synop/2025/2025_12_s.zip` on 2026-01-08, 01-12 and 01-30, and of
  `terminowe/synop/2025/2025_01_s.zip` on 2026-02-05. It has no entry for the 2025 per-station
  files, which carry `last-modified` 2026-02-17. Entries have a date only, no time, and one entry
  reads `16.01.2025` between `15.01.2026` and `21.01.2026`.
- F17. Today `2025/` holds 59 per-station files and no monthly files; `2026/` holds
  `2026_01_s.zip` to `2026_09_s.zip`.

From the installed `databricks-sdk` 0.161.0 (`uv.lock`), read in
`.venv/lib/python3.12/site-packages/databricks/sdk/`:

- F18. `WorkspaceClient.files` is `FilesExt`, a subclass of `FilesAPI`. `FilesExt` overrides
  `upload` and `download` but not `get_metadata` or `list_directory_contents`.
- F19. `FilesAPI.get_metadata(file_path) -> GetMetadataResponse` sends `HEAD /api/2.0/fs/files…`
  and returns `content_length`, `content_type` and `last_modified`.
- F20. `FilesAPI.list_directory_contents(directory_path, *, page_size=None, page_token=None) ->
  Iterator[DirectoryEntry]` follows `next_page_token` itself. Its docstring: "If there is no
  directory at the specified path, the API returns an HTTP 404 error." `errors/platform.py` maps
  404 to `NotFound`. `DirectoryEntry` has `name`, `path`, `is_directory`, `file_size` and
  `last_modified`.
- F21. `FilesExt.upload(..., overwrite=None)`: "When not specified, defaults to True." `storage.py`
  already passes `overwrite=False` and maps `ResourceConflict` to `RawFileExistsError`.

From the repository:

- F22. `HttpClient.get` returns only the body, and treats every status other than 200 as an error
  (`SourceRequestError` for 4xx), so a `304` would be an error today.
- F23. `check-added-large-files` is enabled in `.pre-commit-config.yaml` without arguments; its
  default in pre-commit-hooks v6.0.0 is 500 KB. The fixture `2025_295_s.zip` is 338453 bytes; the
  2026 monthly files are 1.3M to 1.6M (F7, F12).

From the manual dev run, not in the fixtures README:

- F24. On 2026-11-05, `imgw-archive month 2026-10` stored `2026_10_s.zip` with `last-modified:
  Wed, 04 Nov 2026 13:37:32 GMT` (SHA-256 `979e43c8…1845920`). F11 records a 404 for the same URL
  at about 20:09 UTC on 2026-11-04, more than six hours after that `last-modified`. So
  `last-modified` can be earlier than the time a file becomes available.

### Inferences

- I1. `last-modified` is the file's modification time on the IMGW server, and every replacement
  changes it (F8: the ETag is built from the same mtime). Not stated by IMGW. It is not the
  publication time: a file can carry a `last-modified` from before it was served (F24).
- I2. A later `last-modified` means a later version of the same file. This assumes IMGW does not
  restore older files with their old mtime; nothing seen contradicts it.
- I3. When a year closes, its monthly files are removed and per-station yearly files appear, some
  weeks after the year ends (2025: monthly still replaced on 2026-02-05, yearly dated 2026-02-17;
  F16, F17). Whether both layouts coexist for a while is unknown: only the state after the switch
  was observed. The switch is not logged (F16), so it cannot be detected from `lista_zmian.txt`.
- I4. The data CSVs are Windows-1250 (F14 settles the question left open in F4 for the monthly
  file).
- I5. For per-station files, `NNN` is the last three digits of `NSP` (F15, and `353230295` in the
  fixture). Seen for 58 stations across two layouts, not documented.

## Decision

### 1. File selection: the run names the file

Options:

1. **Explicit file identity** (chosen). A run is asked for one file: a month (`2026-09`, URL
   `2026/2026_09_s.zip`) or a station-year (`2025`, `295`, URL `2025/2025_295_s.zip`). The URL is
   built from a template (F1).
   - Deterministic and testable without network; nothing is discovered at run time.
   - The caller must know which layout applies. A file that does not exist (not yet published,
     F11, or replaced by the other layout, I3) fails with HTTP 404.
2. **Parse the Apache directory listing.**
   - Finds new files without being told.
   - HTML with no contract, local times to the minute and rounded sizes (F12): it cannot identify
     a version, so every file would still need its own request.
3. **Use `lista_zmian.txt` as a change feed.**
   - Lists replacements, which would avoid refetching unchanged files.
   - Dates only, a wrong year in one entry, and the 2025 layout switch is missing (F16). It cannot
     be the source of truth.

Current year versus closed years: the ingestion does not decide between layouts from the calendar,
because the switch happens some weeks into the next year on a date nobody announces (I3). A month
request for a closed year works until the monthly file disappears and then fails with 404; a
station-year request for the current year fails with 404. Which files to request on a schedule is
the DAG's job (point 5).

Five-year files (1966-2000) are out of scope.

### 2. Versions: one directory per distinct version

Options for the version key:

1. **Fetch time or `run_id` only** (what the current-hour ingest does).
   - Never collides, but two runs that see the same file cannot be recognised as the same version.
2. **`last-modified` alone.**
   - Orders versions (I2). Whole seconds (F8); a replacement within the same second would collide.
3. **ETag.**
   - Adds nothing over `last-modified` plus `content-length` (F8) and is Apache-specific.
4. **SHA-256 of the body.**
   - Identifies content exactly, independent of server headers, but does not order versions.
5. **`last-modified` plus SHA-256** (chosen).
   - `last-modified` orders versions; SHA-256 makes the key exact. The same content re-touched with
     a new mtime becomes a second version; bronze can drop it by hash.

Raw path, amending the layout in `docs/standards.md`:

```text
/Volumes/workspace/{env}_raw/landing/imgw/synop_archive/file={stem}/last_modified={YYYYMMDDTHHMMSSZ}/sha256={hex}/run_id={uuid}/
├── {stem}.zip   # the response body exactly as received, under the IMGW file name
└── _SUCCESS
```

- `{stem}` is the IMGW file name without `.zip` (`2026_09_s`, `2025_295_s`), so monthly and yearly
  files of the same year never share a directory.
- `last_modified` is the response header converted to UTC, without colons in the path segment.
  A response without a parseable `last-modified` breaks the contract (`SourceSchemaError`): the
  version cannot be named.
- `run_id` stays, so a run that fails during upload leaves an unmarked directory, as today, and
  the next run writes beside it instead of colliding with it.
- The version comes from the `GET` response's own headers, not from a separate `HEAD`, so the
  stored body and its version label always belong to the same response.

### 3. Duplicates: skip a version that already has a complete run

Options:

1. **Always store** (like the current-hour ingest).
   - Simplest. A daily run over nine 2026 monthly files (about 1.6 MB each, F7) would store about
     14 MB a day of mostly identical copies; Free Edition storage limits were not checked.
   - Two runs with no upstream change leave different raw state, which conflicts with invariant 2.
2. **Skip if the same version is already stored** (chosen).
   - A re-run with no upstream change writes nothing, so it is idempotent.
   - The file is still downloaded (needed for the hash), which is cheap at these sizes.
   - Needs listing and metadata calls on the volume.
3. **Conditional `GET` with `If-None-Match` or `If-Modified-Since`.**
   - The server supports it (F10) and it would save the download.
   - Needs the last stored validators read back from the volume and `304` handling in
     `HttpClient` (F22). Deferred: the saving is small and the hash check in option 2 is needed
     anyway.

Mechanism, using only methods verified in the installed SDK (F18-F21):

1. Download, validate (point 4), hash, and build the version directory.
2. `list_directory_contents(version_dir)`: `NotFound` means the version is new.
3. Otherwise, for each `run_id=` entry, `get_metadata(f"{entry.path}/_SUCCESS")`; `NotFound`
   means that run is incomplete.
4. If any run is complete, store nothing and log that the version is already stored. Otherwise
   upload `{stem}.zip` and then `_SUCCESS` under a new `run_id`, with `overwrite=False`.

Two runs started at the same moment can both store the same version; bronze treats any complete
run under a version directory as that version, so the duplicate is harmless.

### 4. Validation before storage

Checked at ingestion, in this order; any failure stores nothing:

| check | error | why at ingestion |
|---|---|---|
| HTTP 200 (existing `HttpClient`) | `SourceRequestError` | |
| `last-modified` present and parseable | `SourceSchemaError` | the version is named from it |
| body length equals `content-length` | `SourceIncompleteError` | a truncated body must not become a version |
| zip opens and the member's CRC-32 matches (checked by `ZipFile.read`) | `SourceSchemaError` | a corrupt archive is useless downstream and cannot be replaced (invariant 1) |
| exactly one member, named `s_t_{MM}_{YYYY}.csv` or `s_t_{NNN}_{YYYY}.csv` | `SourceSchemaError` | F13; a different layout needs a new contract |
| member decodes as `cp1250` | `SourceSchemaError` | I4; also rejects the five bytes undefined in cp1250 (F14) |
| every row has 107 fields with a quote-aware parser | `SourceSchemaError` | F3, F13; a column change breaks every silver read |
| identity: every `ROK` equals the year, every `MC` the month (monthly), one `NSP` ending in `NNN` (yearly) | `SourceIncompleteError` | like the single-hour check in ADR 0005: the path must describe the content. The `NNN` rule rests on I5 |

Left to silver, because the file is stored as received and these are row-level rules:

- Parsing values, status columns (`8`, `9`), coded values (`997`, `998`, `999`) and the older
  `0`-with-status form of missing values (F6).
- Missing hours (F5) and missing stations: neither is an error at ingestion, because both occur in
  valid files.
- Value ranges, duplicates within a file, and precedence between versions.

No limit on the uncompressed size is set, because no source gives a number; the largest member seen
is about 16 MB (F13).

### 5. The monthly-to-yearly switch

Options:

1. **The request names the layout; a 404 fails the run** (chosen). The scheduler decides which
   files to request, and a 404 for a monthly file of a closed year is the signal to switch to the
   station-year files for that year.
2. **Automatic fallback**: request a period, try the monthly file, and on 404 try the yearly files.
   - Hides the switch, but turns one request into up to 60, needs the station list (point 6) and
     makes "not published yet" look the same as "switched".
3. **Detect the switch from the listing or `lista_zmian.txt`.** Rejected for the reasons in point 1
   and F16.

Consequences for later layers: monthly versions stored before the switch stay in raw under their
own `file=` directories. Silver needs a precedence rule for a station-hour that appears in both
layouts; the proposed rule is that the version with the latest `last_modified` wins regardless of
layout (I2). That rule belongs in the silver ADR.

### 6. Station selection: support station-year files now, defer which stations

- Station-year files are needed now: the first real archive fixture is one (`2025_295_s.zip`);
  history before 2026 exists only in this layout; and 2026 will switch to it early in 2027 (I3).
- Choosing which stations to fetch can wait. The CLI takes one explicit station number. The
  station set changes between years (F15), so a fixed list would be wrong; whether the DAG uses
  the listing, `wykaz_stacji.csv` or the station codes in the latest monthly file is a separate
  decision, made with the backfill DAG.

## Consequences

- `HttpClient` must also return response headers (F22).
- The raw layout in `docs/standards.md` gains a second shape for the archive (point 2). Bronze
  must read `last_modified` and `sha256` from the path.
- `FilesClient` grows `list_directory_contents` and `get_metadata`, so test fakes must implement
  them.
- Testing the monthly layout needs a real monthly fixture, and every 2026 monthly file is over the
  500 KB pre-commit limit (F23). The smallest, `2026_02_s.zip` (1407644 bytes), is saved as
  `tests/fixtures/imgw/terminowe-synop-2026-02_2026-11-04.zip`. In `.pre-commit-config.yaml`,
  `tests/fixtures/imgw/` is excluded from the default `check-added-large-files` entry and checked
  by a second entry with `--maxkb=2048`; every other path keeps the 500 KB limit.
- If I2 is wrong (an older version restored with an older mtime), ordering by `last_modified` picks
  the wrong version. The hash still keeps every version.
- If I5 is wrong for some station, its file fails the identity check and is not stored until the
  contract is fixed. This is deliberate: we prefer a failed run to a mislabelled file.
- Not verified: whether `list_directory_contents` on a missing directory in a managed volume really
  returns 404 (F20 is the SDK docstring). The manual dev run must confirm it.
- Silver must not use `last_modified` as a publication date: it is the server file time, which
  can be earlier than the time the file became available (F24, I1).
- The terms-of-use question in the fixtures README (high-value data) is unchanged by this ADR.

## Amendments

### 2026-12-29: ingestion rejects what silver would fail on

`check_rows` checked the field count and the identity of the rows, but not the values. A bad value
would have been stored and would have failed `silver_weather` for every station on each run, for as
long as the month is in the range. Local runs on edited fixture rows confirmed it; none of the 14
stored versions has such a row (557,501 rows). This replaces the "Left to silver" list of decision 4
for the values, the statuses and the duplicates; missing hours and stations stay allowed.

- `check_rows` now applies the rules of silver (ADR 0021) to NSP, POST, the hour, TEMP, FWR, NOG
  and their statuses, and rejects a repeated station and hour, line ends other than CRLF,
  and a quote or a backslash inside a value, which Spark and the `csv` module read differently.
- A rejected version is not stored, so silver keeps the last good one. The scheduled run retries
  the file until the end of January of the next year (ADR 0007, decision 5); the error says so.
- The rules are written twice, because the Airflow image has no PySpark. A test feeds one
  list of bad records to both; a new rule in silver needs a new case there.
- Rejected: skipping single rows with a warning, which is easy to miss.
