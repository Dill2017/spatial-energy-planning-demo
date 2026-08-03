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

### 1. A build pipeline (4 notebooks, serverless)

| Notebook | What it demonstrates |
|---|---|
| `01_ingest_uk_data` | Pulls public data straight from source into Unity Catalog (governed catalog / schema / Volume). No pre-baked tables. |
| `02_vector_spatial` | **Native vector spatial SQL** — point-in-polygon spatial joins, proximity/distance in metres, **H3 hexagonal aggregation**, and region roll-ups. The "GIS does this, slowly" workload, as governed SQL. Ends with **inline maps** (project points, H3 capacity mesh, region choropleth). |
| `03_raster_geobrix` | **Raster on the lakehouse** with [geobrix](https://github.com/databrickslabs/geobrix) — reads a wind-resource GeoTIFF and reduces it onto the same H3 mesh. No desktop raster tools. Renders the raster **inline** (geobrix VizX) + an H3 wind choropleth. |
| `04_suitability` | Fuses resource + existing capacity + headroom into a transparent, weighted **site-suitability score** per hexagon, and maps the result **inline** over GB. |
| `05_curate_metadata` | Makes the data **Genie-ready**: table + column comments, PK/FK, and a pre-joined spatially-aware view (`gold_cell_planning`) so natural-language questions become correct spatial SQL. |

Every spatial step **renders as a map right inside the notebook** — no export to a GIS
desktop, no FME hop. See [Notebook visualisations](#notebook-visualisations) for the how and why.

### 2. An AI/BI dashboard
Custom-geometry **choropleths** rendered directly from `GEOMETRY` columns — regions, the H3
hex mesh, and the suitability surface — plus capacity KPIs and technology/status breakdowns.
No third-party mapping tool.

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

**Prerequisites:** the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) (v0.281+),
authenticated to a workspace with a **serverless SQL warehouse** and permission to create a
catalog/schema. Serverless environment must support **DBR 18 GA spatial** (spatial SQL + H3).

```bash
# 1. Configure — pick your workspace profile, catalog, schema, warehouse
./setup.sh

# 2. Deploy + build the data + start the app
./deploy.sh
```

`setup.sh` writes your choices to `.env`; `deploy.sh` runs `bundle validate`, `bundle deploy`,
runs the build job (populating all tables), and starts the app. See
[`docs/TALK_TRACK.md`](docs/TALK_TRACK.md) for how to run the demo live.

### Configuration

| Variable | Meaning | Default |
|---|---|---|
| `catalog` | Unity Catalog for all assets | `geo_sme_emea_catalog` |
| `schema` | Schema (database) for the tables/volume | `neso_sep` |
| `warehouse_id` | Serverless SQL warehouse (dashboard + Genie + app) | — |
| `raster_volume` | UC Volume for raw downloads + raster + the geobrix wheel | `geo_raw` |

Override any at deploy time: `databricks bundle deploy --var catalog=my_cat --var schema=my_schema`.

---

## Repository layout

```
spatial-energy-planning-demo/
├── databricks.yml              # Bundle definition + variables + target
├── setup.sh / deploy.sh        # Interactive config + one-command deploy
├── resources/                  # DAB resources: schema+volume, job, dashboard, app, genie
├── src/
│   ├── notebooks/              # 01_ingest → 02_vector → 03_raster → 04_suitability
│   ├── dashboards/             # AI/BI dashboard (.lvdash.json)
│   └── app/                    # Databricks App (site-suitability, writeback)
└── docs/                       # Talk track + slides
```

---

*Built with public data. Not affiliated with or endorsed by any data provider named above.*
