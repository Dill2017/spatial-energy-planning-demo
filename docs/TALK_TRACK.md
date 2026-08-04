# Talk track — Spatial Energy Planning on Databricks

*A ~30-minute "art of the possible" demo for a spatial-planning audience that knows GIS well
but hasn't seen what the data platform can do spatially. The goal is not to replace their GIS —
it's to move the everyday spatial work onto the platform and reserve GIS for the specialist last
mile.*

**Audience note:** build platform concepts up from what they already know in the GIS world.
Anchor every capability to a GIS equivalent (a feature class, a spatial join, a raster tool,
Model Builder) before going deeper.

---

## 0 · Framing (2 min)

> "You already do this brilliantly in your GIS stack. What we want to show today isn't a
> replacement — it's how much of the *everyday* spatial work — aggregating to a hex mesh,
> scoring where new sites should go, publishing a map, answering 'what's the number for my
> region' — can run directly on the data platform, governed and fast, so your GIS specialists
> are freed for the genuinely advanced work only they can do."

Set the three-part thesis you'll prove:
1. **Process** spatial data natively — vector *and* raster — no export to a desktop.
2. **Visualise** it — real choropleths, including your hex mesh — with no third-party map tool.
3. **Democratise** it — anyone can ask spatial questions in plain English, and act on them.

One line to land: *"Single source of truth, spatially enabled — the map reads the same governed
row your analysts and models do."*

---

## 1 · The data (2 min) — `01_ingest`

Open the ingest notebook briefly. Points to make:

- **100% public, recognisable data.** The Renewable Energy Planning Database (every GB
  renewable/storage project — location, technology, capacity, planning status), ONS boundaries,
  and a Global Wind Atlas resource raster. *"This is your world — real projects, real
  boundaries, real wind resource."*
- **No pre-baked tables.** The job downloads from source and builds everything. *"Anyone can
  deploy this and get the identical result — it's a bundle, it's reproducible, it's governed by
  Unity Catalog from the first byte."*
- Coordinates arrive in **British National Grid** — the platform reprojects with `ST_Transform`.
  *"It speaks your coordinate systems."*

---

## 2 · Vector spatial — the core wedge (8 min) — `02_vector_spatial`

This is the heart of the demo. Each of these is a workload they currently send to GIS.

**a) Point-in-polygon (spatial join).** Tag every project with its region and local authority.
> "A spatial join — identity in ArcGIS terms — as one line of SQL. And the optimizer adds a
> spatial index automatically: spatial joins here run ~17× faster than they used to."

**b) Proximity / distance.** Nearest operational site in metres, in British National Grid.
> "Distance, buffers, 'what's within X km' — the bread and butter of siting analysis — native,
> in true metres."

**c) H3 hexagonal aggregation — the moment to slow down.** Aggregate capacity to an H3 hex mesh.
> "You mentioned hexagonal-mesh aggregation can be slow on the desktop for large areas. Here it's
> a `GROUP BY` over a generated column — the whole of GB, in seconds. And we cluster the table on
> the H3 id, so map and drill-down queries skip straight to the cells they need."

*This is the single most resonant point for a GIS audience that has waited on hex processing.*

**d) Region roll-up with geometry.** Sets up the dashboard: one row per region, capacity
aggregated, boundary geometry carried through.

---

## 2b · *Why* it's fast — the clustering benchmark (4 min) — `06_clustering_benchmark`

The payoff to the "hex aggregation is slow" thread. Don't just assert it's fast — **prove the
mechanism**, live.

- Build a national planning surface: **every GB hex × 5 planning horizons × 5 technologies,
  ~5M rows**, each carrying its boundary geometry. Store it **twice** — plain, and
  `CLUSTER BY (h3_id)`. *Identical data, identical file sizing — only the physical layout differs.*
- Run the queries a map actually issues — **pan to a viewport, click a cell** — and count the
  **data files scanned**:

  | Query | Unclustered | Clustered by `h3_id` | I/O reduction |
  |---|---|---|---|
  | Cell drill-down | ~4–5 files | **1 file** | ~4–5× |
  | Map viewport (~200 hexes) | all files | **1–2 files** | ~4–5× |
  | Wide viewport (~1,300 hexes) | all files | ~3 files | ~1.7× |

  *(Exact file counts vary run-to-run — the surface is randomised — but the clustered table
  consistently reads a small fraction. Read the live numbers off the notebook / dashboard.)*

> "On the desktop the whole layer is one file — every pan and click reads all of it. Here, one
> `CLUSTER BY (h3_id)` co-locates hexes that are near each other, so a map query opens a handful
> of files and **skips the rest**. Same data, same query — I'm measuring files read, not seconds,
> so it's the mechanism, not a warm cache."

- **The honest caveat, shown not hidden:** a `region_name` filter (not the clustering key) scans
  the same files either way. *"Clustering helps the column you query on — cluster on what you
  filter. That's the rule, and it's why we clustered on the H3 id: it's what the map filters on."*
- This same benchmark is on the dashboard's **Clustering performance** page — the performance
  story lands in the BI tool a planner actually uses, not just a notebook.

*This is the single most resonant technical moment for a GIS audience that has waited on hex
processing — you've answered their specific pain with a number they can reproduce.*

---

## 3 · Raster on the lakehouse (5 min) — `03_raster_geobrix`

The "surely raster has to live in specialist software?" myth.

- Read a **wind-speed-at-100 m** GeoTIFF for GB with **geobrix** (Databricks Labs, the successor
  to Mosaic), lightweight tier, on **serverless** — no GDAL install, no init script.
- **Tessellate the raster onto the same H3 mesh** and reduce to a mean wind speed per hexagon.
> "Now the resource surface lives on the *same hexagons* as the capacity data. Raster and vector,
> one grid, one join — that's the thing that's genuinely painful to do across two systems."

---

## 4 · Site suitability — analysis that means something (4 min) — `04_suitability`

Fuse resource + existing grid/capacity + headroom into a transparent, weighted suitability score
per hex.
> "This is multi-criteria site suitability — a flagship GIS workflow — as explainable SQL. Every
> component score is visible; nothing is a black box. And because the weights are parameters, a
> planner can change what 'good' means and re-rank instantly — which is exactly what the app does."

---

## 5 · Visualise — AI/BI dashboard (4 min)

Open the dashboard.
- **Custom-geometry choropleths** rendered straight from `GEOMETRY` columns — the region map, the
  **H3 hex mesh**, and the suitability surface.
> "No third-party mapping tool, no export. These polygons — including your hexagons — are drawn
> from the governed table itself. The visualisation layer is native."
- Capacity KPIs, technology split, and pipeline-status breakdown alongside.

---

## 6 · Democratise — Genie (3 min)

Open the Genie space, ask live:
- *"Which region has the most wind capacity awaiting construction?"*
- *"Show me the hexagons with the highest suitability score."*
> "The person who just needs a number doesn't wait for a GIS analyst or a PDF. They ask. This is
> how you get the wider business off spreadsheets and into the single source of truth."

---

## 7 · The wow — site-suitability app (5 min)

Open the Databricks App.
1. Show the interactive **H3 suitability map**.
2. **Move the weight sliders** (resource vs. grid proximity vs. headroom) — the map re-ranks live.
> "The planner decides what matters. The analysis re-runs on the governed data in real time."
3. **Save a shortlist** — write chosen cells back to a governed table.
> "Analyse *and* act, in one governed place. The shortlist is now a table your team — or your GIS
> platform — can pick up. That's the loop closed without leaving the platform."

---

## 8 · Close (2 min)

Reframe the boundary, don't claim territory:
> "Everything you saw — proximity, suitability, hex aggregation, choropleths, natural-language
> Q&A, an interactive planning app — ran on the platform, on one governed copy of the data. Your
> GIS specialists keep the advanced cartography, network tracing, and field workflows they're best
> at — but they're no longer the bottleneck for the everyday 80%. Single source of truth,
> spatially enabled, open to everyone."

**If asked "so do we still need our GIS / the middleware?"**
> "Keep your GIS for the specialist last mile — and when you publish platform data to it, there
> are live, no-copy connectors (ArcGIS Custom Data Feed / Koop) so you're not maintaining an
> export-and-sync pipeline. A lot of what a mediation tool does today — the transform and enrich
> step — is exactly what you just saw run natively, governed, with lineage."

---

## Appendix — capability cheat-sheet (for Q&A)

| They ask about… | Say |
|---|---|
| Spatial SQL maturity | `ST_` functions + `GEOMETRY`/`GEOGRAPHY` types are **GA (DBR 18, May 2026)**; 80+ functions; spatial joins auto-indexed ~17× faster |
| H3 | 39 built-in functions, no install, since DBR 11.2 |
| Raster | geobrix (Databricks Labs, successor to Mosaic); lightweight tier on serverless, heavyweight (GDAL) for classic clusters |
| Governance | Unity Catalog across every asset — lineage, permissions, audit; row/column security available |
| Performance at scale | Liquid Clustering on H3; serverless; Photon |
| Maps in dashboards | AI/BI custom-geometry choropleths from `GEOMETRY` columns; point maps |
| Connecting to Esri | ArcGIS Custom Data Feed (runs in ArcGIS Server, no copy, writeback) or Koop (no server license) |
| Coordinate systems | `ST_Transform` between any EPSG (BNG 27700 ↔ WGS84 4326 shown here) |
