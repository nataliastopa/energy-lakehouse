# 0012. Bronze design

## Status

Accepted (amended 2026-12-28)

Identifiers redacted before publication (2026-11-11).

## Date

2026-11-06

## Context

Issue #51. Bronze reads raw files from the `landing` volume (layout in `docs/standards.md`, Data
layout in Databricks) and must read only run directories that contain `_SUCCESS`. Raw holds
several complete runs per PSE business date, because PSE partitions are always stored again and a
rerun stores both reports again (ADR 0009), and some IMGW hours have more than one complete run:
those stored before ADR 0008, and two runs racing on the same hour (ADR 0008, Consequences).

### Facts

Documentation, checked on 2026-11-06:

- F1. Auto Loader supports "Unity Catalog volumes (`/Volumes/`)". On volumes, "File notifications
  without file events" are unsupported, so it uses directory listing.
  Sources: https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/,
  https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/file-detection-modes
- F2. No Auto Loader option restricts input to directories that contain a marker file. The
  documented `pathGlobFilter` matches file names only.
  Sources: https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/options,
  https://spark.apache.org/docs/4.2.0/sql-data-sources-generic-options.html
- F3. Text reader `wholetext`: "If true, read each file from input path(s) as a single row."
  Source: https://spark.apache.org/docs/4.2.0/sql-data-sources-text.html
- F4. `_metadata.file_path` is the "File path of the input file" and the column "is available for
  all input file formats".
  Source: https://docs.databricks.com/aws/en/ingestion/file-metadata-column
- F5. Spark's CSV compression codecs are `none`, `bzip2`, `gzip`, `lz4`, `snappy` and `deflate`;
  zip is not one of them. Source: https://spark.apache.org/docs/4.2.0/sql-data-sources-csv.html
- F6. Volumes "provide Portable Operating System Interface (POSIX)-style paths".
  Source: https://docs.databricks.com/aws/en/volumes/volume-files

Smoke test on dev, 2026-11-06, serverless environment version 6:

- F7. `os.scandir` over `/Volumes/workspace/dev_raw/landing/pse/rce-pln/` found 90 partitions,
  90 `run_id=` directories, all with `_SUCCESS`, in 11.3 s: about 0.12 s per partition.
- F8. `open()` and `zipfile` on `2025_295_s.zip` in the volume took 0.3 s; the single member
  `s_t_295_2025.csv` decoded as `cp1250` with `BIAŁYSTOK` intact.
- F9. `multiLine` JSON reads gave one row per PSE page (a `value` array) and one row per station
  for an IMGW synop page (62 rows), so the shape of a parsed page differs by source.

### Options considered

1. **Batch job that lists complete run directories** (chosen).
   - Reads exactly the runs that have `_SUCCESS`; plain Python over POSIX paths (F6), testable
     locally with a temporary directory.
   - Listing cost grows with the number of partitions listed (F7), so the range must be bounded.
2. **Auto Loader on `_SUCCESS` files, then a batch read of each run.**
   - Auto Loader tracks which runs are done, but needs a checkpoint and a `foreachBatch`, and
     still reads the pages outside Auto Loader (F2).
3. **Auto Loader on the page files.**
   - Simplest stream, but it would ingest pages of incomplete runs (F2), which the raw layout
     forbids.

## Decision

### 1. Input: complete runs within a partition range

- A batch job in `spark/jobs/`, no Auto Loader.
- The job lists `run_id=` directories that contain `_SUCCESS`, only within a partition range
  derived from the triggering data interval plus a fixed lookback: PSE `business_date=` dates and
  IMGW `measured_at=` hours. The lookback length is chosen, with its reason, in the pull request
  that adds the job.
- IMGW archive versions are listed per `file=` directory.
- A full scan of a report is a manual mode, run in batches because of the Free Edition quota
  (`docs/standards.md`, Environment constraints). At about 0.12 s per partition (F7), listing the
  whole PSE history from June 2024 takes minutes.

### 2. Tables and key

- One table per source and report in `{env}_bronze`.
- Columns: `source`, `report`, `raw_partition` (the partition path segment or segments between
  the report and `run_id=`), `run_id`, `file_name`, `body` (string), `ingested_at_utc`.
- Key: `(source, report, raw_partition, run_id, file_name)`.
- Writes are `MERGE ... when not matched then insert` only. A run already in bronze is never
  updated, so a rerun for the same interval leaves the table unchanged (invariant 2).

### 3. Reading files

- JSON pages: `spark.read.text` with `wholetext=True`, one row per file (F3), with
  `_metadata.file_path` giving the path from which `raw_partition`, `run_id` and `file_name` are taken
  (F4). The body is kept exactly as stored; no JSON parsing in bronze.
- IMGW archive: Spark cannot read zip (F5). The job opens each zip on the driver with `open()` and
  `zipfile` (F6, F8), in `spark/jobs/`, and writes one row per CSV member, decoded from `cp1250`.
  `file_name` is the member name. No UDFs.

### 4. Left to silver

Parsing JSON and CSV, exploding PSE `value` (F9), casting to `Decimal`, and choosing one run among
several complete runs of the same partition all belong to silver.

## Consequences

- Bronze is a faithful, append-only copy of complete raw runs, including duplicate runs; silver
  must deduplicate them.
- A run stored for a partition outside the range, such as a backfill (ADR 0009), is not picked up
  by scheduled runs; the manual mode covers it.
- The archive body is held in driver memory; the largest member seen is about 16 MB (ADR 0006,
  F13). Not verified: creating a DataFrame from a string that size through Spark Connect. The
  first dev run of the archive job checks it.
- Fallback if that fails: the driver extracts the CSV member into a managed volume
  `{env}_bronze.staging` (created by Terraform in a later pull request), and bronze reads it with
  `spark.read.text` and `wholetext=True`. Raw stays untouched; staging holds derived copies only.
  Not verified: whether the text reader can decode `cp1250`; F3's page documents no encoding
  option, so the driver may have to write the member as UTF-8.
- The listing logic and row building are pure Python and DataFrame code and are unit-tested
  locally (ADR 0010); the MERGE is checked on dev.

## Amendments

### 2026-11-06: lookback

- Scheduled runs list business dates from 7 days before the data interval to its end. A catchup
  after a week offline writes partitions at most a week back, so 7 days covers them; a longer gap
  is loaded by the same job with a wide range (manual mode). Issue #57.

### 2026-11-07: IMGW synop and archive, one bronze job

Decisions (issue #59):

- One job `bronze-{target}` (`resources/bronze.yml`) with the parameters `source`, `report`,
  `from_date` and `to_date` replaces `bronze-pse-{target}`. An empty parameter means "not given".
  The valid pairs are `pse/rce-pln`, `pse/his-wlk-cal`, `imgw/synop` and `imgw/synop_archive`.
- `imgw/synop` needs both dates. They are UTC days, both ends included, and cover every
  `measured_at=` hour in them. The pages are read like PSE pages (text reader, `wholetext`).
- `imgw/synop_archive` takes no dates. Every `file=/last_modified=/sha256=/run_id=` directory with
  `_SUCCESS` is loaded, and a rerun adds nothing because of the insert-only MERGE.
- The archive is unzipped on the driver (`spark/jobs/archive_zip.py`) and each CSV member decoded
  from `cp1250` to a string. One row per member, `file_name` the member name. A member that does
  not end in `.csv`, or a zip without members, fails the run with `RawLayoutError`.
- One `createDataFrame` and one MERGE per archive run directory, so the driver holds one version
  at a time.

Dev results:

- `createDataFrame` over Spark Connect worked for the largest member seen,
  `s_t_10_2026.csv` from `2026_10_s.zip`: 16420144 characters (run <id>, environment
  version 6). The staging fallback in Consequences is not needed.
- Run <id> loaded 11 archive versions into 11 rows; a repeat added 0. Synop for
  2026-11-06..2026-11-07 loaded 7 rows (the 7 stored hours); a repeat added 0. `pse/rce-pln`
  2026-11-05..2026-11-06 through the new job added 0 rows; the table stayed at 881.
- With `sync.exclude: ["*"]` the deploy uploaded no bundle files and the wheel task ran.

### 2026-12-28: PSE lookback replaced

The 7-day lookback now applies to `imgw/synop` only. PSE ranges start on the first day of the
previous month ([ADR 0013](0013-transform-trigger.md), amendment 2026-12-28).
