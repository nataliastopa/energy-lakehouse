# IMGW archive: closing a year

Once a year, by hand. During the year the daily runs keep silver on the newest version of every
month. On 1 February the archive ingest and silver move on to the new year, so the closed year needs
one last load and one check. Background: [ADR 0025](adr/0025-late-imgw-archive-corrections.md).

**When:** between about 5 and 15 February, once that day's `transform` has finished. Not earlier,
because IMGW replaced `2025_01_s.zip` as late as 2026-02-05. Not later, because IMGW removes the
monthly files of a closed year; the files that replaced them for 2025 are dated 2026-02-17. The
steps are for dev; prod is covered in ADR 0025.

**Not planned for 2026.** The dev secret expires on 2027-02-03 and is not renewed, and the prod
secret was deleted on 2026-12-30 ([ADR 0007](adr/0007-airflow-runtime.md#amendments)). To resume,
create new secrets first.

## 1. Load the closed year for the last time

Set `YEAR` to the year that has just closed. Run the commands one at a time from the repository
root, each only after the one before succeeded.

```sh
YEAR=2026
el() { docker compose exec -T airflow-scheduler /opt/energy-lakehouse/venv/bin/python -m "$@" < /dev/null; }

el energy_lakehouse.ingestion scheduled imgw-archive "$((YEAR + 1))-01-31T15:00:00Z"
el energy_lakehouse.transform manual imgw synop_archive
el energy_lakehouse.transform manual imgw synop --from-date "${YEAR}-01-01" --to-date "${YEAR}-12-31" --layer silver
```

The warning `monthly file not found, tolerated` does not fail the command: IMGW has already replaced
that monthly file with one file per station and year. If all 12 months are missing, the first
command fetched nothing. Continue anyway, but a correction published after the last January run is
then lost, and the check below cannot show it, because bronze does not have it either.

## 2. Check that silver has the newest versions

Run this in the Databricks SQL editor. It only reads, and it needs no change for another year.

```sql
with versions as (
    select
        regexp_extract(raw_partition, 'file=([^/]+)', 1) as file,
        regexp_extract(raw_partition, 'last_modified=([^/]+)', 1) as last_modified,
        run_id
    from workspace.dev_bronze.imgw_synop_archive
),

newest as (
    select file, max(last_modified) as last_modified
    from versions
    group by file
),

-- Each archive row can come from two files: its month or its station-year.
silver as (
    select
        date_format(observed_utc, 'yyyy-MM') as month,
        station_id,
        source_run_id,
        date_format(observed_utc, 'yyyy_MM') || '_s' as month_file,
        date_format(observed_utc, 'yyyy') || '_' || station_id || '_s' as station_file
    from (
        select
            station_id,
            source_run_id,
            convert_timezone(current_timezone(), 'UTC', cast(observed_at_utc as timestamp_ntz)) as observed_utc
        from workspace.dev_silver.weather_hourly
        where source = 'archive'
    )
),

grouped as (
    select month, station_id, source_run_id, month_file, station_file, count(*) as row_count
    from silver
    group by month, station_id, source_run_id, month_file, station_file
),

checked as (
    select
        g.month,
        g.station_id,
        g.source_run_id,
        g.row_count,
        max(v.last_modified) as loaded,
        max(n.last_modified) as newest
    from grouped as g
    left join newest as n on n.file in (g.month_file, g.station_file)
    left join versions as v on v.file = n.file and v.run_id = g.source_run_id
    group by g.month, g.station_id, g.source_run_id, g.row_count
),

months as (
    select date_format(m, 'yyyy-MM') as month
    from (
        select explode(sequence(
            (select to_date(min(month) || '-01') from silver),
            add_months(trunc(current_date(), 'MM'), -1),
            interval 1 month
        )) as m
    )
)

select
    m.month,
    count(distinct c.station_id) as stations,
    coalesce(sum(c.row_count), 0) as silver_rows,
    coalesce(sum(case when c.loaded = c.newest then c.row_count end), 0) as rows_from_newest,
    coalesce(sum(case when c.loaded = c.newest then 0 else c.row_count end), 0) as rows_from_older
from months as m
left join checked as c on m.month = c.month
group by m.month
order by m.month
```

**Correct result:** 12 rows for the closed year, each with `silver_rows` above 0 and
`rows_from_older` equal to 0. The newest month may have 0 rows until IMGW publishes it, around the
5th working day of the next month.

**When `rows_from_older` is above 0,** repeat the last command of step 1 and run the query again:

- The rows are gone: silver had not loaded a newer version, and now it has. This is likely when the
  number covers most of a month or whole stations (about 700 rows per station and month).
- The rows stay: IMGW removed those hours, or a whole station, from the newer version. This is a
  known limitation. Change nothing in the tables and add the case to ADR 0025.

**When a month other than December has 0 rows:** stop and look at the log of `ingest_imgw_archive`;
that file was never stored.

## 3. Only if December has 0 rows

IMGW may have published December only in the station-year files. Its change log has no monthly
December file for 2017, 2018, 2022 and 2024. In a new terminal, first set `YEAR` and `el` again as
in step 1.

```sh
URL=https://danepubliczne.imgw.pl/data/dane_pomiarowo_obserwacyjne/dane_meteorologiczne/terminowe/synop
STATIONS=$(curl -fsS "${URL}/${YEAR}/" | grep -oE "${YEAR}_[0-9]{3}_s\.zip" | sort -u | cut -d_ -f2)
echo "$STATIONS" | grep -c .

for n in $(echo "$STATIONS"); do
  el energy_lakehouse.ingestion imgw-archive station-year "$YEAR" "$n" || echo "FAILED: $n"
  sleep 1
done
```

- The number printed before the loop is the number of stations; for 2025 it was 59. If it is 0 and
  `curl` printed no error, IMGW has not published the station-year files yet: try again a week
  later.
- If a station printed `FAILED`, run the loop again. Files already stored are skipped. If the same
  station fails again, read its error, go on without it and add the case to ADR 0025.
- Then repeat the last two commands of step 1 and the check in step 2.

If December has rows, do not load the station-year files (ADR 0025, Consequences).

The next scheduled `transform` refreshes gold.
