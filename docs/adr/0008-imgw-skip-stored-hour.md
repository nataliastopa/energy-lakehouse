# 0008. Skip an IMGW synop hour that is already stored

## Status

Accepted. The `ingest_imgw` DAG is removed by ADR 0024; the rule still holds for the `imgw` command.

## Date

2026-11-06

## Context

Issue #45. The `ingest_imgw` DAG runs every 15 minutes, and the synop API serves only the newest
hour (ADR 0005), so up to four runs fetch the same hour. ADR 0005 accepted that each run stores
the hour again under a new `run_id`. Raw is append-only (invariant 1), so every extra copy stays
forever, and two runs with no upstream change leave different raw state (invariant 2).

The archive ingest already skips a version with a complete run (ADR 0006, point 3) through
`has_complete_run` in `ingestion/storage.py`. ADR 0006 left open whether `list_directory_contents`
on a missing directory in a managed volume returns 404. The manual dev run of
`ingest_imgw_archive` on 2026-11-06 confirmed it: it stored new versions of `2026_01_s` to
`2026_08_s`, so `has_complete_run` was called on missing directories and returned False without
error.

## Decision

- The run fetches and validates the hour first, as in ADR 0005; the partition still comes from
  the response, never from the clock.
- If `measured_at={hour}` then has a run directory with `_SUCCESS`, the run uploads nothing, logs
  that the hour is already stored, and exits 0.
- A run directory without `_SUCCESS` does not count as stored: the hour is stored again under a
  new `run_id`.
- The check is the existing `has_complete_run`, shared with the archive ingest.

This replaces the ADR 0005 consequence that a run made before IMGW publishes a new hour stores
the previous hour again.

## Consequences

- A run that sees an already stored hour writes nothing to the volume.
- `ingest_imgw` has `max_active_runs=1`, so two runs storing the same hour at the same moment can
  only come from a manual CLI run next to a scheduled one. Both then store it, as every run did
  before this ADR, so downstream layers must still accept more than one complete run per hour.
- If IMGW changed the values of an hour after a run stored it, the later values would not be
  stored. This has not been observed.
- Each run makes one extra listing call, plus one metadata call per run directory of the hour.
