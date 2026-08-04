# Spatial Energy Planning on Databricks

> **Strategic spatial energy planning — vector, raster, dashboards, natural-language Q&A, and an interactive site-suitability app — done natively on Databricks.**

This is a self-contained, deployable demo for energy and public-sector organisations that
run **strategic (spatial) energy planning** — deciding *where* new generation, storage, and
network investment should go — and today split that work across a data platform and a
separate desktop/enterprise GIS stack.

It shows how much of that spatial work — proximity, suitability, hotspot and hexagonal-mesh
analysis, choropleth visualisation, and self-service Q&A — can be done **directly on the data
platform**, leaving specialist GIS for the genuinely advanced cartographic and analyst-driven
last mile.

Everything here runs on **100% public data** and is built by a single job, so any workspace
that deploys this bundle reproduces the identical demo.

---

## The problem it addresses

Spatial planning teams commonly hit the same friction:

- **Two copies of the truth.** Authoritative data lives in the lakehouse; a copy is exported
  into a GIS store on a schedule. Latency, drift, and "which version is right?" follow.
- **Spatial work trapped in specialist tools.** Aggregating to a hexagonal mesh, scoring site
  suitability, or running proximity analysis is sent to a GIS desktop/server — slow for large
  areas, hard to govern, and inaccessible to the wider (non-GIS) business.
- **A middleware tax.** An ETL/mediation tool is often inserted between the platform and GIS
  purely to move and transform spatial data, adding a component to run, secure, and pay for.
- **Insight bottlenecks.** Business users who just need "what's the number for my region?"
  wait on a GIS analyst or a 400-page PDF.

## The idea: shift the boundary left

Keep specialist GIS for what it's genuinely best at — advanced cartography, network tracing,
field data collection, and analyst workflows — but move the **everyday 80%** of spatial
processing and visualisation onto the platform, where it's governed, fast, and open to
everyone. This demo makes that case with real data and working assets.

---

## What's in the demo

A single Databricks Asset Bundle (DAB) deploys:

### 1. A build pipeline (6 notebooks, serverless)

| Notebook | What it demonstrates |
|---|---|
| `01_ingest_uk_data` | Pulls public data straight from source into Unity Catalog (governed catalog / schema / Volume). No pre-baked tables. |
| `02_vector_spatial` | **Native vector spatial SQL** — point-in-polygon spatial joins, proximity/distance in metres, **H3 hexagonal aggregation**, and region roll-ups. The "GIS does this, slowly" workload, as governed SQL. Ends with **inline maps** (project points, H3 capacity mesh, region choropleth). |
| `03_raster_geobrix` | **Raster on the lakehouse** with [geobrix](https://github.com/databrickslabs/geobrix) — reads a wind-resource GeoTIFF and reduces it onto the same H3 mesh. No desktop raster tools. Renders the raster **inline** (geobrix VizX) + an H3 wind choropleth. |
| `04_suitability` | Fuses resource + existing capacity + headroom into a transparent, weighted **site-suitability score** per hexagon, and maps the result **inline** over GB. |
| `05_curate_metadata` | Makes the data **Genie-ready**: table + column comments, PK/FK, and a pre-joined spatially-aware view (`gold_cell_planning`) so natural-language questions become correct spatial SQL. |
| `06_clustering_benchmark` | Answers *"why is the hex mesh fast here?"* — builds a ~5M-row national planning surface, stores it twice (plain vs `CLUSTER BY (h3_id)`), and **measures files scanned** for the queries a map issues (viewport pan, cell drill-down). **Liquid Clustering** skips 60–90% of the data; a `region_name` control shows the honest "cluster on what you query" caveat. Writes `gold_clustering_benchmark`. |

Every spatial step **renders as a map right inside the notebook** — no export to a GIS
desktop, no FME hop. See [Notebook visualisations](#notebook-visualisations) for the how and why.

### 2. An AI/BI dashboard
Custom-geometry **choropleths** rendered directly from `GEOMETRY` columns — regions, the H3
hex mesh, and the suitability surface — plus capacity KPIs and technology/status breakdowns.
No third-party mapping tool. A **Clustering performance** page charts the files-scanned delta
(clustered vs not) from `06_clustering_benchmark` — the performance story in the BI tool itself.

### 3. A Genie space
Ask the spatial data questions in plain English ("which region has the most wind capacity
awaiting construction?") — self-service spatial insight for non-GIS users.

### 4. A site-suitability app (the interactive piece)
A Databricks App with an interactive H3 map where a planner tunes the scoring weights
(resource vs. grid proximity vs. headroom), watches sites re-rank live, and **saves a
shortlist back to a governed table** — the analyse-and-action loop, in one place.

---

## Data sources (all public, Open Government Licence / open data)

| Source | Provider | What it is | Used for |
|---|---|---|---|
| **Renewable Energy Planning Database (REPD)** | DESNZ (UK gov) | Every utility-scale renewable & storage project in GB — location (British National Grid coordinates), technology, capacity (MW), planning status | The real "where is generation being built / proposed" dataset |
| **Regions (December 2023 boundaries)** | ONS Open Geography Portal | Boundaries of the 9 statistical regions of England (`GEOMETRY` polygons) | Region choropleths + spatial joins |
| **Local Authority Districts (December 2023)** | ONS Open Geography Portal | ~360 LAD boundaries | Finer-grained "bottom-up" roll-ups |
| **Wind speed at 100 m** | Global Wind Atlas | Modelled mean wind speed surface for GB (GeoTIFF raster) | The resource layer for wind site suitability |

> These are stand-ins that any similar organisation will recognise. Swap in your own asset
> registers, network models, environmental constraint layers, or resource rasters — the
> patterns are identical.

### What the data means (planning context)

- **Capacity (MW)** — the scale of a generation/storage project. Summed per region/hex it
  shows where energy supply is concentrating.
- **Development status** — where a project sits in the planning pipeline (Operational →
  Under Construction → Awaiting Construction → Application Submitted → …). "Pipeline" capacity
  is future supply not yet built.
- **British National Grid (EPSG:27700)** — the UK's projected coordinate system, in metres.
  Distances and buffers are computed here; a WGS84 (EPSG:4326) copy is kept purely for map
  rendering.
- **H3** — Uber's hexagonal hierarchical spatial index. A hex mesh is the standard way to
  aggregate point/areal data into comparable, equal-ish-area cells for planning.
- **Site suitability** — a multi-criteria score combining resource quality, proximity to
  existing grid/generation, and remaining headroom, to rank where new sites make sense.

---

## The Databricks capabilities on show

| Capability | Where | Note |
|---|---|---|
| **Spatial SQL — `ST_` functions + `GEOMETRY`/`GEOGRAPHY` types** | `02`, `04` | GA in DBR 18 (May 2026); 80+ functions; spatial joins auto-indexed (~17× faster) |
| **H3 hexagonal indexing** | `02`, `03`, `04` | 39 built-in functions, no install |
| **Raster processing (geobrix)** | `03` | Databricks Labs library, lightweight tier on serverless — no GDAL install |
| **Unity Catalog** | all | Governed catalog / schema / Volumes; lineage & permissions across every asset |
| **Liquid Clustering** | `02`, `04` | On the H3 id — data skipping for map viewport / drill-down queries |
| **Serverless compute** | all | No cluster management |
| **AI/BI dashboards with custom-geometry maps** | dashboard | Choropleths straight from `GEOMETRY` columns |
| **AI/BI Genie** | Genie space | Natural-language Q&A over the spatial tables |
| **Databricks Apps + writeback** | app | Interactive analysis and action, governed by UC |

---

## Notebook visualisations

A big part of the "you don't need to leave the platform" story is that the spatial outputs
**render as interactive maps inside the notebooks themselves** — not just as tables, and not
by exporting to a GIS desktop. Each processing notebook ends with a map cell.

| Notebook | Map | Library | Why this library |
|---|---|---|---|
| `02` | Renewable project **points** (14k, coloured by technology, sized by capacity) | **Plotly** (`px.scatter_map`) | The one library Databricks `display()` renders **natively** — no `displayHTML` needed. Token-free Carto basemap, handles 14k points effortlessly. |
| `02` | **H3 capacity** hex mesh + **region** choropleth | **pydeck** (deck.gl `H3HexagonLayer`, `GeoJsonLayer`) | deck.gl renders H3 cells **straight from the `h3_id`** — no geometry conversion. It's the only option with a native H3 layer, and looks great in a demo. Region polygons come from `ST_AsGeoJSON`. |
| `03` | The **wind raster** (inline) + H3 wind choropleth | **geobrix VizX** (`plot_raster`) + pydeck | `plot_raster` is purpose-built to render a raster tile inline (matplotlib, fully offline) — the cleanest way to show raster on the lakehouse, and geobrix is already loaded for the processing. |
| `04` | The **site-suitability** surface over GB | **pydeck** (`H3HexagonLayer`) | Same H3-from-id pattern; the score ramp matches the app's legend so the notebook and the app tell one visual story. |

**Why these three and not kepler.gl / folium widgets?** On Databricks **serverless**, the
Jupyter-widget rendering path (ipywidgets comm protocol) is unreliable — `keplergl`'s widget
and pydeck's `r.show()` don't render dependably. The patterns here deliberately avoid widgets:

- **Plotly** → `fig.show()` / `display(fig)` (native Databricks support).
- **pydeck** → `displayHTML(deck.to_html(as_string=True))` (self-contained HTML, not the widget).
- **geobrix VizX** → matplotlib output (no widget, no CDN, works offline).

None of them need a **Mapbox token** — basemaps are the token-free Carto styles. `plotly` and
`pydeck` are declared as job dependencies in `resources/build_job.yml`; for interactive
(non-job) runs each notebook has a commented `%pip install` cell you can enable.

---

## Deploy it

This is designed to deploy cleanly on **any** Databricks workspace — nothing is hardcoded to
the workspace it was built on. `setup.sh` runs a full **preflight** that checks every
dependency below and tells you exactly what (if anything) to fix before you deploy.

### Prerequisites

| # | Requirement | Why | How to check / get it |
|---|---|---|---|
| 1 | **Databricks CLI ≥ 0.239.0** | Apps-in-bundles support | `databricks --version` · [install](https://docs.databricks.com/dev-tools/cli/install.html) |
| 2 | **Authenticated CLI profile** | Everything runs through it | `databricks auth login --profile <name>` |
| 3 | **Unity Catalog** on the workspace | Governed catalog/schema/volume + `GEOMETRY` types | `databricks metastores current -p <profile>` |
| 4 | **An existing catalog** you can write to | Holds all demo assets | needs `USE CATALOG` + `CREATE SCHEMA`/`VOLUME`/`TABLE` (see gotcha #1) |
| 5 | **A serverless SQL warehouse** | Dashboard, Genie, and app query through it | SQL → SQL Warehouses → Create → *Serverless* |
| 6 | **Serverless notebook compute w/ DBR 18 GA spatial** | Native `ST_`/`GEOMETRY`/H3 in the build job | default on serverless env v5+ (nothing to configure) |
| 7 | **Databricks Apps enabled** *(optional)* | Only the interactive app needs it | `databricks apps list -p <profile>` — everything else works without it |
| 8 | **Outbound internet from serverless** | The pipeline downloads public data + the geobrix wheel at run time | see gotcha #5 if egress is locked down |

You do **not** need to pre-create the schema or volume (the bundle owns them) — only the
**catalog** must exist first.

### Two commands

```bash
# 1. Configure + preflight — pick your workspace profile, catalog, schema, warehouse.
#    Verifies CLI version, auth, UC, catalog privileges, serverless warehouse, Apps,
#    and network reachability. Writes your choices to .env. Deploys nothing.
./setup.sh

# 2. Deploy + build the data + start the app (idempotent — safe to re-run).
./deploy.sh
```

`deploy.sh` runs `bundle validate` → `bundle deploy` → the build job (downloads public data and
populates every table) → Genie space curation → starts the app. See
[`docs/TALK_TRACK.md`](docs/TALK_TRACK.md) for how to run the demo live.

### Configuration

| Variable | Meaning | Default |
|---|---|---|
| `catalog` | Unity Catalog for all assets (must already exist) | `geo_sme_emea_catalog` |
| `schema` | Schema (database) for the tables/volume | `neso_sep` |
| `warehouse_id` | Serverless SQL warehouse (dashboard + Genie + app) | — |
| `raster_volume` | UC Volume for raw downloads + raster + the geobrix wheel | `geo_raw` |

`setup.sh` prompts for all of these and writes them to `.env`. To deploy without the wizard,
override at deploy time:

```bash
databricks bundle deploy -p <profile> \
  --var catalog=my_cat --var schema=my_schema \
  --var warehouse_id=<id> --var raster_volume=geo_raw
```

> **Note:** the defaults point at the workspace this was built on. Always set `catalog` and
> `warehouse_id` for your own workspace — the app's catalog/schema come from these vars (via
> `resources/app.yml`), *not* from `src/app/app.yaml`, so overriding them is all you need.

---

## Troubleshooting / common gotchas

Ordered by how often they bite a first-time deploy. `setup.sh` catches most of these before you deploy.

**1 · `CREATE CATALOG` fails / "MANAGED LOCATION required."**
On accounts using **Default Storage**, a bare `CREATE CATALOG` needs an explicit managed
location. The demo does **not** create the catalog for you — create one that works on your
account first (Catalog Explorer → Create Catalog, choosing a storage location if prompted), then
point `catalog` at it. You need `CREATE SCHEMA`, `CREATE VOLUME`, and `CREATE TABLE` on it;
`setup.sh` verifies this by creating and dropping a scratch schema.

**2 · The app deploys but errors with "Missing required environment variable" or queries the wrong catalog.**
Runtime env for the app is defined in **`resources/app.yml` (`config.env`)**, driven by your
`--var` values — *not* in `src/app/app.yaml`. A literal `value:` in `app.yaml` is uploaded
verbatim and won't pick up your catalog/schema. If you edited env, edit it in `resources/app.yml`
and redeploy. (`app.py` fails loudly rather than silently using the wrong catalog.)

**3 · `ST_*` / `GEOMETRY` functions "not found," or H3 errors.**
Native spatial SQL is **GA on DBR 18** (serverless environment v5+). Make sure the build job runs
on serverless (it has no cluster block, so it does by default) and your SQL warehouse is recent.
On an old classic cluster these functions won't resolve.

**4 · No serverless SQL warehouse / app can't connect.**
The dashboard, Genie, and app all need a **serverless** SQL warehouse id. Create one and re-run
`setup.sh`. A classic (non-serverless) warehouse may work for SQL but serverless is assumed
throughout.

**5 · Pipeline download step fails (`IncompleteRead`, timeouts, 404).**
The `01_ingest` notebook downloads public data **from the serverless compute** at run time:
  - *Flaky large files* — the downloader already retries with resumable HTTP ranges and skips
    files already staged in the Volume. Just re-run the `ingest` task; partial files resume.
  - *Locked-down egress* — if serverless can't reach the public internet, pre-stage the files
    into the Volume out-of-band (`databricks fs cp <local> dbfs:/Volumes/<cat>/<schema>/geo_raw/…`)
    and re-run; the notebook skips anything already present.
  - *A source URL 404s* (a dataset was re-published) — update the URL constants at the top of
    `src/notebooks/01_ingest_uk_data.py` (REPD quarterly link on gov.uk; ONS layers on the ONS
    Open Geography Portal).

**6 · geobrix wheel won't install (404 / version).**
geobrix isn't on PyPI — `01_ingest` downloads the wheel from its GitHub release into the Volume,
and `03_raster` installs it from there. If the pinned version 404s, bump `GEOBRIX_VERSION` at the
top of `01_ingest_uk_data.py` to a current [release](https://github.com/databrickslabs/geobrix/releases).
The raster step degrades gracefully — if geobrix or the raster is unavailable, `04_suitability`
falls back to a neutral wind layer so the rest of the demo still builds.

**7 · Genie space curation step fails or is skipped.**
`deploy.sh` calls `resources/genie/curate_genie_space.py` (needs `python3`). It's best-effort
(`|| true`) — if it fails, the tables, dashboard, and app are unaffected; re-run the script
manually with `<profile> <catalog> <schema> <warehouse_id>`.

**8 · App runs but shows no data.**
Confirm the build job finished (all tables populated) and that the **app's service principal**
has `SELECT` on the schema and `MODIFY` on `candidate_sites` (writeback target). Grant with
`GRANT SELECT ON SCHEMA <cat>.<schema> TO \`<app-sp>\`;`.

---

## Repository layout

```
spatial-energy-planning-demo/
├── databricks.yml              # Bundle definition + variables + target
├── setup.sh / deploy.sh        # Interactive config+preflight / one-command deploy
├── .env                        # Written by setup.sh (profile, catalog, schema, warehouse) — gitignored
├── resources/                  # DAB resources: schema+volume, job, dashboard, app (env!), genie
├── src/
│   ├── notebooks/              # 01_ingest → 02_vector → 03_raster → 04_suitability → 05_curate → 06_clustering_benchmark
│   ├── dashboards/             # AI/BI dashboard (.lvdash.json)
│   └── app/                    # Databricks App — app.py + app.yaml (command only; env lives in resources/app.yml)
└── docs/                       # Talk track + slides
```

---

*Built with public data. Not affiliated with or endorsed by any data provider named above.*
