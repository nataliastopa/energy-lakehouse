# 0017. AI/BI dashboard managed by the bundle

## Status

Accepted (amended 2026-12-30)

## Date

2026-11-09

Dashboard IDs redacted before publication (2026-12-29).

## Context

Issue #76. Gold answers when energy is cheapest and what shifting a cycle saves (ADR 0016), but
nothing shows it yet. Jobs are deployed with a bundle (ADR 0011, ADR 0015). A dashboard is easier
to lay out in the AI/BI editor than to write as JSON by hand, but a dashboard edited only in the UI
has no review, history or second environment.

### Facts

Checked on 2026-11-09 against the installed Databricks CLI v1.23.0 and its source.

- F1. `databricks bundle generate dashboard` takes `--existing-id`, `--existing-path`,
  `--resource`, `-d/--resource-dir` (default `resources`), `-s/--dashboard-dir` (default `src`),
  `-f/--force`, `--watch` and `--bind`. `--bind` is registered and then hidden from `--help`
  (`MarkHidden("bind")`); it cannot be combined with `--resource`. The documentation lists it:
  "Automatically bind the generated resource with the existing one in the workspace."
  Sources: https://github.com/databricks/cli/blob/v1.23.0/cmd/bundle/generate/dashboard.go,
  https://docs.databricks.com/aws/en/dev-tools/cli/bundle-commands
- F2. With `--existing-id`, the CLI writes `<dashboard-dir>/<key>.lvdash.json` and
  `<resource-dir>/<key>.dashboard.yml`; `<key>` is `--key` or the normalised display name. The
  YAML holds only `display_name`, `warehouse_id` (the dashboard's literal ID) and `file_path`
  (`bundle/generate/dashboard.go`, `ConvertDashboardToValue`). With `--resource`, it reads the ID
  and `file_path` from the bundle and rewrites only the JSON (`updateDashboardForResource`).
  Source: https://github.com/databricks/cli/blob/v1.23.0/bundle/generate/dashboard.go
- F3. The dashboard resource has `dataset_catalog` and `dataset_schema`. The CLI v1.23.0 JSON
  schema describes them as the default catalog and schema for all datasets that "overrides the
  catalog specified in individual dataset definitions"; the resources page describes them as the
  default for datasets that do not name one. The dataset queries here name neither, so both
  readings give the same result. Sources:
  https://github.com/databricks/cli/blob/v1.23.0/bundle/schema/jsonschema.json,
  https://docs.databricks.com/aws/en/dev-tools/bundles/resources
- F4. `embed_credentials`: when true, queries run with the deployment identity's credentials for
  every viewer; when false (the default), with each viewer's own credentials.
  Source: https://docs.databricks.com/aws/en/dev-tools/bundles/resources
- F5. Changes made in the UI are not written to the local JSON. A deploy whose local JSON differs
  from the dashboard in the workspace fails with an error; `bundle deploy --force` overwrites the
  workspace dashboard with the local one.
  Source: https://docs.databricks.com/aws/en/dev-tools/bundles/resources
- F6. Dashboard parameters: a date range is read as `:p.min` and `:p.max`, and "All" sets the
  parameter to null; a multi-value parameter needs **Allow multiple selections** and
  `array_contains`. A relative default is typed as `now-{n}d/d`, for example `.min` `now-30d/d`
  and `.max` `now/d`. Field filters only filter "resolved dataset results".
  Sources: https://docs.databricks.com/aws/en/dashboards/parameters,
  https://docs.databricks.com/aws/en/dashboards/filters
- F7. sqlfluff 4.5.0 with the `databricks` dialect reads `:date_range.min` as the `:` path
  operator (LT01 and RF03 errors). Its placeholder templater with a regex for `:name.field` leaves
  `date_range.min` as a column reference, which still fails RF03.

### Options considered

1. **Bundle-managed dashboard, built in the UI and exported with `generate --bind`** (chosen).
   - Laid out in the editor, reviewed and deployed like the jobs.
   - The JSON is generated, so the dataset SQL lives twice: in `dashboards/datasets/*.sql` and
     inside the JSON.
2. **Dashboard edited only in the UI.**
   - No review, history or prod copy.
3. **Dashboard JSON written by hand.**
   - The `.lvdash.json` format is not documented field by field; it would be guessed.

## Decision

- Dataset SQL in `dashboards/datasets/*.sql`, one file per dataset, reading only
  `fct_energy_price`, `mart_cheapest_windows` and `mart_shift_savings` without catalog or schema.
  The bundle sets `dataset_catalog: workspace` and `dataset_schema: ${bundle.target}_gold` (F3).
- Filters are parameters, not field filters, because the datasets aggregate over the selected
  business dates (F6). Default date range: the last 90 days, `now-90d/d` to `now/d` (F6).
- The appliance filter takes its values from its own dataset, `appliances`, so the list does not
  shrink with the selection and appliance names are not typed into the dashboard (invariant 6).
- The dashboard is built from `dashboards/README.md`, then exported with
  `generate dashboard --existing-id <id> --key energy_prices --dashboard-dir dashboards --bind`
  (F1, F2). The YAML is then edited by hand: `warehouse_id: ${var.sql_warehouse_id}`,
  `dataset_catalog`, `dataset_schema`, `embed_credentials: false`. Later UI changes come back
  with `--resource energy_prices --force`, which leaves the YAML alone (F2).
- `embed_credentials: false` (F4): viewers use their own Unity Catalog grants, and no one reads
  gold through the deployer's privileges. Today the only viewer is the admin, who has `SELECT` on
  `dev_gold` (ADR 0015).
- A deploy that fails on drift (F5) is resolved by re-syncing the JSON and reviewing the diff,
  not by `--force`, unless the UI change is meant to be discarded.
- sqlfluff does not check `dashboards/datasets/` (F7); the pre-commit hook stays on
  `^dbt/models/`. Once the JSON exists, a pytest checks that each dataset query in it equals its
  `.sql` file.

## Consequences

- Sharing the dashboard with anyone else needs `SELECT` on `{env}_gold` (and `USE_SCHEMA`) and
  `CAN_USE` on the warehouse for that person, or a new decision on `embed_credentials`.
- A prod dashboard needs the prod target (ADR 0011) and the admin's grants on `prod_gold`, which
  do not exist today.
- The dataset SQL is not linted; its style is checked only in review until sqlfluff parses
  dashboard parameters.
- The bundle's `sync` uploads only `dbt/` (ADR 0015). Not verified: that deploy reads
  `file_path` locally and needs no synced copy of `dashboards/`. Decided by the first deploy.
- Not verified: that one filter widget can drive the same parameter in several datasets (F6 does
  not say so). Decided while building the dashboard.

## Amendments

### 2026-11-09: dashboard built and exported

Reported by the admin, and read from the exported files:

- A1. Exported with the command in Decision:
  `generate dashboard --existing-id <id> --key energy_prices --dashboard-dir dashboards --bind`.
  It wrote `dashboards/energy_prices.lvdash.json` and `resources/energy_prices.dashboard.yml`
  and reported "Successfully bound".
- A2. One page, "Overview". Five datasets, named as the files in `dashboards/datasets/`.
  `date_range` is a Date Range parameter; `appliance` is a String parameter with multiple
  selections.
- A3. One filter drives the same parameter in several datasets: yes. "Date range" drives
  `date_range` in four datasets; "Appliance" takes its values from `appliances.appliance` and
  drives `appliance` in two. This closes the open point in Consequences.
- A4. The dataset editor has a catalog and schema picker; the JSON stores `catalog: workspace` and
  `schema: dev_gold` in every dataset. `dataset_catalog` and `dataset_schema` replace them on
  deploy: the CLI v1.23.0 cloud acceptance test `dataset-catalog-schema` deploys a dataset stored
  with `foobar`/`foobar` under `dataset_catalog: main` and `dataset_schema: default`, reads back
  `main`/`default`, and checks that the plan shows no drift afterwards. This settles the
  difference in F3; the JSON is not edited.
  Source: https://github.com/databricks/cli/tree/v1.23.0/acceptance/bundle/resources/dashboards/dataset-catalog-schema
- A5. The "Date range" filter widget defaults to `now-90d/d` to `now/d`. The parameters in the
  datasets keep static defaults, 2026-10-01 to 2026-11-30, which the widget default replaces
  (F6).
- A6. The "Appliance" filter widget has no default, so each dataset's own default applies:
  `savings_per_appliance` defaults to `dishwasher`, `cheapest_start_hours` to none. Open:
  the savings widgets open on the dishwasher alone. Fix in the UI (clear that default), then
  re-sync the JSON with `--resource energy_prices --force`.
- A7. The `appliances` query in the UI was pasted without the file's leading comment; the comment
  was removed from the file, whose reason is in Decision. The drift test
  (`tests/unit/test_dashboard_datasets.py`) compares each dataset's query with its `.sql` file,
  ignoring trailing whitespace only, and checks that datasets and files match one to one.
- Still open until the first `bundle deploy -t dev`: whether deploy needs `dashboards/` synced
  (Consequences) and whether the bound dashboard deploys without a drift error.

### 2026-11-09: first dev deploy

Reported by the admin:

- A8. The appliance default in `savings_per_appliance` was cleared in the UI (now All) and the
  JSON re-exported with `generate dashboard --resource energy_prices --force`. Only the JSON
  changed; the hand-edited YAML lines stayed (F2). The drift tests passed (4). This closes A6.
- A9. The first deploy after `--bind` failed with a "remote modifications" error, caused by the
  UI edit after binding (F5). With `--force`, the plan was
  `recreate resources.dashboards.energy_prices`, which gives the dashboard a new ID and URL and
  needs `--auto-approve` in a non-interactive console. Accepted for dev only, because the
  content is in the repository. Likely cause of the recreate: the UI dashboard lived outside the
  bundle's folder; not verified. Result: 2 created, 1 deleted; a second deploy showed 0 changed.
- A10. The recreated dashboard has a new ID; deploy publishes it
  (`.../dashboardsv3/<id>/published`). Charts and filters work with `embed_credentials: false`,
  with the admin as viewer.
- A11. The deploy did not need `dashboards/` uploaded; `sync` still uploads only `dbt/`. This
  closes the open point in Consequences.
- A12. Rule from here on, in `dashboards/README.md`: edit in the UI, then
  `generate dashboard --resource energy_prices --force`, then deploy. Never `deploy --force`
  without reading the plan first.

### 2026-11-10: price vs renewables (issue #86)

Reported by the admin:

- A13. Datasets `price_vs_renewables` and `pv_and_price_by_local_hour` were added in the UI with
  catalog `workspace`, schema `dev_gold` and `date_range` as a Date Range parameter. The Date
  range filter now drives `date_range` in six datasets.
- A14. "Daily price vs renewable share" is a Scatter on the raw values. "Average PV, wind and
  price by local hour" is a Combo chart with a dual axis: PV and wind as stacked bars on the left
  axis, the price as a line on the right axis, X categorical. The two-chart fallback in
  `dashboards/README.md` was not needed.
- A15. The JSON was re-exported with `generate dashboard --resource energy_prices --force`: only
  the JSON changed, the hand-edited YAML stayed (F2), and `make test` passed, drift tests
  included.
- A16. Update path after a UI edit: a plain `bundle deploy -t dev` stopped with "modified
  remotely", as expected after a UI edit (F5). `bundle deploy -t dev --force` then updated the
  dashboard in place: 1 changed, no recreate, same ID. A second deploy showed 0 changed. So after a
  UI edit and a re-sync, `--force` is needed and updated in place here, unlike the recreate in
  A9; reading the plan first (A12) still applies.

### 2026-12-29: names and texts edited in the JSON

- A17. Displayed names, number formats and text widgets are now edited directly in
  `energy_prices.lvdash.json`. Option 3 was rejected because the format would have been guessed.
  Here nothing is written from scratch: the exported file stays the base, and the added fields
  follow published examples (A18). In return, all names change in one reviewed diff, and comparing
  the JSON before and after shows that nothing else changed.
- A18. Sources of the fields. `displayName`, table columns, series names and
  `format: number-percent`:
  [Databricks widget guide](https://github.com/databricks/databricks-agent-skills/blob/main/plugins/databricks/claude/skills/databricks-aibi-dashboards/references/1-widget-specifications.md).
  `axis.title` on bar and scatter charts:
  [Databricks sample dashboard](https://github.com/databricks/bundle-examples/blob/main/knowledge_base/dashboard_nyc_taxi/src/nyc_taxi_trip_analysis.lvdash.json).
  Series names and axis titles in a version 2 combo chart: only a
  [third-party export](https://github.com/orne-eng/orne-eng/blob/main/databricks/Emissions%20Dashboard.lvdash.json);
  the guide describes version 1. The text widgets copy the one already in the file.
- A19. Queries, aggregations, filters, datasets, chart types and titles are unchanged. The widgets
  below the new text about the yearly saving move down by its height, 2 rows; their size, column
  and order stay.
- A20. This narrows A12: new datasets, fields, charts and filters are still made in the UI and
  exported. Tests check that every charted field and axis has a name and that both texts equal
  `dashboards/README.md`.
- Not verified until the next dev deploy: that every name is drawn, including `axis.title` on the
  line chart, for which no example was found, that the percent format works
  on the X axis of the scatter chart, and that a new export returns the same JSON.

### 2026-12-30: names and texts checked on dev

- A21. Closes the open points after A20. After the dev deploy, every name is drawn, including the
  axis titles of the line chart, and the X axis of the scatter chart shows percentages. The
  dashboard JSON read back from the workspace equals `energy_prices.lvdash.json`.
