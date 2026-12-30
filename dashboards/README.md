# Energy prices dashboard

An AI/BI dashboard on the gold marts, deployed with the bundle (ADR 0017). It is built once in
the Databricks UI from this spec, then exported into the repository; displayed names and texts are
edited in the exported JSON (section 6). The SQL in `datasets/` is the
source of each dataset; the exported `energy_prices.lvdash.json` must contain the same queries.

Costs and prices are the energy component only: RCE plus excise and VAT, without seller margin or
distribution fees (ADR 0016).

## 1. Datasets

Create a dashboard in the workspace, open the **Data** tab and add one dataset per file, named
after the file without `.sql`, with the file's SQL pasted unchanged. The queries name tables
without catalog or schema. While building, set the dataset's catalog and schema in the Data tab
to `workspace` and `dev_gold`; after export, the bundle sets them with `dataset_catalog` and
`dataset_schema`.

| Dataset | Reads | One row per |
| --- | --- | --- |
| `savings_per_appliance` | `mart_shift_savings` | appliance |
| `daily_gross_price` | `fct_energy_price` | business date |
| `avg_price_by_local_hour` | `fct_energy_price` | local hour (0-23) |
| `cheapest_start_hours` | `mart_cheapest_windows` | appliance and local start hour |
| `appliances` | `mart_shift_savings` | appliance; only feeds the appliance filter |

Parameters, defined in each dataset that uses them:

| Parameter | Type | Used in | Default |
| --- | --- | --- | --- |
| `date_range` | Date, range | `savings_per_appliance`, `daily_gross_price`, `avg_price_by_local_hour`, `cheapest_start_hours` | fixed dates, replaced by the default of the **Date range** filter |
| `appliance` | String, **Allow multiple selections** | `savings_per_appliance`, `cheapest_start_hours` | empty (all appliances) |

Run each dataset once with its defaults before building widgets.

## 2. Filters

Add both at the top of the canvas.

1. **Date range**: filter type *Date range picker*. Under **Parameters**, connect
   `date_range` of all four datasets that define it. Type the default as `now-90d/d` to `now/d`
   rather than picking dates in the calendar.
2. **Appliance**: filter type *Multiple values*. Under **Fields**, choose `appliances.appliance`
   (the list of values). Under **Parameters**, connect `appliance` of `savings_per_appliance` and
   `cheapest_start_hours`.

## 3. Widgets

Each dataset already returns one row per category, so a measure set to *Sum* shows the stored
value unchanged. Axes, legends and table headers show the names from
[Names shown on the charts](#names-shown-on-the-charts), not the column names.

| # | Title | Type | Dataset | Fields |
| --- | --- | --- | --- | --- |
| 1 | Average savings per cycle (PLN) | Bar | `savings_per_appliance` | X: `appliance`; Y: Sum of `avg_savings_pln_per_cycle` |
| 2 | Estimated yearly savings (one cycle per day) | Table | `savings_per_appliance` | `appliance`, `avg_savings_pln_per_cycle`, `estimated_yearly_savings_pln`, `business_date_count` |
| 3 | Daily gross energy price (PLN/kWh) | Line | `daily_gross_price` | X: `business_date`; Y: Sum of `min_energy_price_gross_pln_per_kwh`, `avg_energy_price_gross_pln_per_kwh`, `max_energy_price_gross_pln_per_kwh` (three series) |
| 4 | Average price by local hour (PLN/kWh) | Bar | `avg_price_by_local_hour` | X: `local_hour`; Y: Sum of `avg_energy_price_gross_pln_per_kwh` |
| 5 | Start hour of the cheapest window | Bar | `cheapest_start_hours` | X: `start_local_hour`; Y: Sum of `window_start_count`; Color: `appliance` |

Add a text widget under widget 2: "Estimate, not a forecast: the average saving in the selected date
range times 365. It assumes each appliance runs once every day; fewer cycles save proportionally
less. Energy component only (RCE, excise, VAT)."

Local hours follow Europe/Warsaw: hour 2 is missing on the 23-hour day and counts eight periods on
the 25-hour day.

## Price vs renewables

Two more datasets, added as in section 1, each with the `date_range` parameter defined as there:

| Dataset | Reads | One row per |
| --- | --- | --- |
| `price_vs_renewables` | `mart_price_vs_renewables` | business date |
| `pv_and_price_by_local_hour` | `fct_energy_price` inner join `fct_grid_generation` | local hour (0-23) |

Connect `date_range` of both datasets to the existing Date range filter.

| # | Title | Type | Dataset | Fields |
| --- | --- | --- | --- | --- |
| 6 | Daily price vs renewable share | Scatter | `price_vs_renewables` | X: `renewable_share`; Y: `avg_energy_price_gross_pln_per_kwh` |
| 7 | Average PV, wind and price by local hour | Combo | `pv_and_price_by_local_hour` | X: `local_hour`; bars: Sum of `avg_pv_generation_mw`, `avg_wind_generation_mw`; line on a second axis: Sum of `avg_energy_price_gross_pln_per_kwh` |

The Combo chart allows the second axis: PV and wind as stacked bars on the left axis, the price as
a line on the right axis, X `local_hour` as categorical (ADR 0017, A14).

## Wind vs wind generation

One more dataset, added as in section 1, with the `date_range` parameter defined as there:

| Dataset | Reads | One row per |
| --- | --- | --- |
| `wind_vs_wind_generation` | `mart_weather_vs_generation`, days with full station and hour coverage only | business date |

Connect `date_range` of the dataset to the existing Date range filter.

Add a text widget under widget 8 with the attribution that the IMGW-PIB terms (§ 5 ust. 3 and 4,
https://danepubliczne.imgw.pl/regulations) require for processed data, verbatim: "Źródłem
pochodzenia danych jest Instytut Meteorologii i Gospodarki Wodnej – Państwowy Instytut Badawczy.
Dane Instytutu Meteorologii i Gospodarki Wodnej – Państwowego Instytutu Badawczego zostały
przetworzone."

| # | Title | Type | Dataset | Fields |
| --- | --- | --- | --- | --- |
| 8 | Daily wind speed vs wind generation | Scatter | `wind_vs_wind_generation` | X: `avg_wind_speed_ms`; Y: `avg_wind_generation_mw` (raw values) |

## Names shown on the charts

Only the displayed names change, and the X axis of widget 6 shows percentages; fields, aggregations
and queries stay as above. Appliance values stay as stored, for example `tumble_dryer`. Widget 5
stacks the appliances, so a bar counts one window per day and appliance, not days.

| # | Field | Shown name |
| --- | --- | --- |
| 1 | X | Appliance |
| 1 | Y | Average saving (PLN per cycle) |
| 2 | `appliance` | Appliance |
| 2 | `avg_savings_pln_per_cycle` | Average saving (PLN per cycle) |
| 2 | `estimated_yearly_savings_pln` | Estimated yearly saving (PLN, one cycle per day) |
| 2 | `business_date_count` | Days in the average |
| 3 | X | Date |
| 3 | Y | Gross price (PLN/kWh) |
| 3 | Series min, avg, max | Daily minimum, Daily average, Daily maximum |
| 4 | X | Local hour (Europe/Warsaw) |
| 4 | Y | Average gross price (PLN/kWh) |
| 5 | X | Start hour (Europe/Warsaw) |
| 5 | Y | Number of cheapest windows |
| 5 | Color | Appliance |
| 6 | X, as a percentage | PV and wind share of demand |
| 6 | Y | Average gross price (PLN/kWh) |
| 7 | X | Local hour (Europe/Warsaw) |
| 7 | Left Y | Average generation (MW) |
| 7 | Right Y | Average gross price (PLN/kWh) |
| 7 | Series PV, wind, price | PV (MW), Wind (MW), Gross price (PLN/kWh) |
| 8 | X | Average wind speed (m/s) |
| 8 | Y | Average wind generation (MW) |

## 4. Export into the bundle

From the repository root, with the dashboard's ID from its URL:

```sh
databricks bundle generate dashboard --existing-id <id> --key energy_prices \
    --dashboard-dir dashboards --bind
```

- Writes `dashboards/energy_prices.lvdash.json` and `resources/energy_prices.dashboard.yml`.
  The defaults would be `src/` and `resources/`; `--key` names both files.
- `--bind` binds the resource key to the existing dashboard, so deploy updates it instead of
  creating a second one. The flag exists in CLI v1.23.0 but is hidden from `--help`.

The generated YAML has only `display_name`, `warehouse_id` (a literal ID) and `file_path`. Edit it
by hand to the form below. The dashboard is defined under the `dev` target only, so prod gets no
copy ([ADR 0023](../docs/adr/0023-prod-release.md), amendment 2026-11-11):

```yaml
targets:
  dev:
    resources:
      dashboards:
        energy_prices:
          display_name: "<as generated>"
          file_path: ../dashboards/energy_prices.lvdash.json
          warehouse_id: ${var.sql_warehouse_id}
          dataset_catalog: workspace
          dataset_schema: ${bundle.target}_gold
          embed_credentials: false
```

## 5. Re-sync after a UI change

Re-running the export command stops on the existing files, and with `--force` it rewrites the
YAML and drops the hand-written lines. To refresh only the JSON:

```sh
databricks bundle generate dashboard --resource energy_prices --force
```

`--resource` reads the dashboard's ID and `file_path` from the bundle and writes only that file;
`--force` is needed because the file exists. Do not combine it with `--bind`; the CLI rejects the
pair. Source: CLI v1.23.0 `cmd/bundle/generate/dashboard.go`, `updateDashboardForResource`
(lines 283-330) and `MarkFlagsMutuallyExclusive("bind", "resource")` (line 523),
https://github.com/databricks/cli/blob/v1.23.0/cmd/bundle/generate/dashboard.go

`bundle deploy` fails when the dashboard in the workspace differs from the local JSON.

Rule for every change made in the UI:

1. Edit the dashboard in the UI.
2. `databricks bundle generate dashboard --resource energy_prices --force`, then review the JSON
   diff and run `make test` (drift tests).
3. `databricks bundle deploy -t dev`. It stops with "modified remotely"; that is expected after
   a UI edit.
4. `databricks bundle deploy -t dev --force`, without `--auto-approve`. Read the output and
   continue only if it shows "Updated dashboards.energy_prices" / 1 changed. If the plan shows a
   recreate or delete, stop: a recreate gives the dashboard a new ID and URL (ADR 0017, A9).
5. `databricks bundle deploy -t dev` again; it must show 0 changed.

Sources: ADR 0017, A8-A12 and A13-A16.

## 6. Change names or texts in the JSON

Only for displayed names, number formats and text widgets (ADR 0017, A17-A20). Anything else goes
through the UI as in section 5.

1. Edit `dashboards/energy_prices.lvdash.json` and the matching text in this file, run `make test`
   and commit. The later steps compare with the commit, and a re-sync overwrites the file.
2. `databricks bundle deploy -t dev`, without `--force`. "Modified remotely" means that someone
   edited the dashboard in the UI and that edit would be lost: stop, re-sync as in section 5 and
   put the names from the commit back into the new JSON. Continue only if the plan updates the
   dashboard, not if it recreates or deletes it.
3. Look at every chart: a field that Databricks does not recognize may be ignored without an
   error.
4. `databricks bundle deploy -t dev` again; it must show 0 changed.
5. `databricks bundle generate dashboard --resource energy_prices --force`; `git diff` must show no
   change in the JSON. If it does, review the difference and commit the exported version.
