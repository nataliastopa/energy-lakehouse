# 0010. Spark runtime and local tests

## Status

Accepted (amended 2026-12-30)

## Date

2026-11-06

## Context

Issue #51. Bronze and silver run as PySpark on Databricks Free Edition serverless compute. The
standards require the PySpark version to be checked in the Databricks documentation and recorded in
an ADR before PySpark is added (`docs/standards.md`, Dependencies). This ADR records the runtime and
how Spark code is tested locally and in CI.

### Facts

Documentation, checked on 2026-11-06:

- F1. Serverless environment version 6 (released 2026-09-03) lists "Python: 3.12.3",
  "Databricks Connect: 19" and "JDK: 17". Versions 3, 4 and 5 also use Python 3.12.3.
  Sources: https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/six,
  https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/
- F2. "Serverless compute always runs using the most recently released version listed here." The
  current release notes list Databricks Runtime 19.
  Source: https://docs.databricks.com/aws/en/release-notes/serverless/
- F3. Databricks Runtime 19 is "powered by Apache Spark 4.2.0" and "only supports JDK 21".
  Source: https://docs.databricks.com/aws/en/release-notes/runtime/19
- F4. PySpark 4.2.0 supports "Python 3.10 and above" and "requires Java 17 or later".
  Source: https://spark.apache.org/docs/4.2.0/api/python/getting_started/install.html
- F5. On serverless, "Only Spark Connect APIs are supported" and "Spark RDD APIs are not
  supported". Spark Connect also defers analysis and name resolution to execution time.
  Source: https://docs.databricks.com/aws/en/compute/serverless/limitations
- F6. The `databricks-connect` package "conflicts with PySpark", and it runs code against a
  workspace, not locally.
  Source: https://docs.databricks.com/aws/en/dev-tools/databricks-connect/python/install

Smoke test on dev, 2026-11-06 (a throwaway bundle outside the repository, destroyed after the run):

- F7. A serverless job with `environment_version: "6"` printed `sys.version` `3.12.3` and
  `spark.version` `4.2.0`. Free Edition accepted environment version 6.
- F8. `spark.read.option("multiLine", True).json()` on a PSE `rce-pln` `page-1.json` without a
  schema inferred `rce_pln` as `double`.

### Options considered

1. **`pyspark==4.2.0` and a local Spark session, pure transformations only** (chosen).
   - Tests run offline in CI and on macOS; the only system requirement is a JDK (F4).
   - Local Spark runs in classic mode, not Spark Connect, so some API differences (F5) appear only
     on Databricks.
2. **`databricks-connect` 19.x.**
   - Runs against the real serverless compute, so Connect behaviour matches.
   - Needs workspace credentials in every test run; CI has none (ADR 0004), and it cannot be
     installed next to `pyspark` (F6).
3. **`pyspark` plus `delta-spark` for local MERGE tests.**
   - Would test MERGE locally, but adds a dependency whose Delta version has to track the
     server's, and Delta on Databricks is not the open-source build.

## Decision

- Serverless jobs set `environment_version: "6"` explicitly (F1, F7).
- Local tests and CI use `pyspark==4.2.0`, matching the server's Spark (F3, F7). Serverless always
  runs the latest Databricks Runtime (F2), so the server moves on its own; when the release notes
  name a new Spark version, the pin is updated in its own pull request.
- JDK 17 locally, the minimum PySpark 4.2.0 accepts (F4) and the version environment 6 lists (F1):
  from Homebrew on macOS, and from `actions/setup-java` pinned by commit SHA in CI, like the other
  actions.
- Only pure `DataFrame -> DataFrame` transformations (`spark/silver/`, bronze row building) are
  unit-tested locally. Reading the volume, MERGE and Delta tables are tested by runs on dev.
- No `databricks-connect` and no `delta-spark`.
- No APIs outside Spark Connect: no `sparkContext`, no RDDs (F5).
- Every read uses an explicit schema; schema inference is not allowed (F8: inference turns a price
  into `double`).

## Consequences

- PySpark is added to `uv.lock` in the pull request that first uses it, as the standards require.
  CI gains a JDK setup step in the same pull request.
- The server can move to a newer Spark before the pin does. Until the pin follows, a local test can
  pass on code that behaves differently on Databricks; the dev run is the check.
- Classic local Spark does not reproduce Spark Connect's deferred analysis (F5), so an error that
  local Spark raises at definition time may appear only at execution on Databricks.
- MERGE logic has no local test; its correctness rests on dev runs.
- Not verified: whether a local Spark session works with `pytest-socket`, which allows only
  `127.0.0.1` and `localhost`. This is checked in the pull request that adds PySpark.
- The server runs JDK 21 (F3) while local runs use JDK 17; only JVM behaviour outside the
  DataFrame API could differ, and project code uses none.

## Amendments

### 2026-12-30: bronze and silver rerun on dev

A one-time check that the same raw files, loaded again, change nothing.

- M1. After the scheduled `transform` of 2026-12-30, the six bronze and silver steps were run once
  with the code of ADR 0025, and the versions of the eight bronze and silver tables they write were
  noted. Then the same six steps were repeated with the same run time, `2026-12-30T15:30:00Z`, and
  so the same date ranges. `dev_bronze.imgw_synop` is not compared: nothing writes to it since
  ADR 0024.
- M2. Result, all columns of all rows of the eight tables compared in both directions: 0 rows gone,
  0 rows added. The table history shows 22 MERGEs, 15 for `imgw_synop_archive` and one for each of
  the other seven tables, each with 0 rows inserted, updated and deleted. All of them belong to the
  six repeated runs, and there was no other operation on the tables in that time.
- M3. Not covered: the ingest, which writes a new raw directory for PSE on every run; gold, which is
  rebuilt every time; and later changes of the code.
- M4. `delta-spark` 4.4.1 works with PySpark 4.2.0 in a local trial, so a local MERGE test is
  possible. It stays out because of the extra dependency and about 85 MB of Java libraries. Revisit
  when the MERGE code changes.
