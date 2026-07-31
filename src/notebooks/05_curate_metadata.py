# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Curate for Genie — metadata, keys, and a spatial view
# MAGIC
# MAGIC Genie answers are only as good as the metadata behind them. Following the
# MAGIC **curation hierarchy** (fix it in the most structural layer that fits):
# MAGIC
# MAGIC 1. **Unity Catalog metadata** — table + every-column comments, PK/FK, so Genie knows
# MAGIC    what each field means and how tables relate. *(this notebook)*
# MAGIC 2. **Pre-joined view** — the frequent spatial joins (point-in-region, H3 shared key)
# MAGIC    materialised once, so Genie is *spatially aware* without inventing `ST_` SQL. *(this notebook)*
# MAGIC 3. Example SQL + text instructions — added to the Genie space itself (see the Genie
# MAGIC    curation step in `resources/genie/`).
# MAGIC
# MAGIC Rich descriptions on **categorical** columns (technology, status, region) also drive
# MAGIC **entity matching**, so a user saying "onshore wind" maps to the canonical value.

# COMMAND ----------

dbutils.widgets.text("catalog", "geo_sme_emea_catalog", "Catalog")
dbutils.widgets.text("schema", "neso_sep", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
spark.sql(f"USE {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md ## 1 · Table + column comments
# MAGIC A description on the table and on **every** column. Spatial columns say *what CRS* and
# MAGIC *what they're for*, so Genie uses `geom` (not lat/long strings) for location logic.

# COMMAND ----------

COMMENTS = {
    "silver_projects_located": {
        "_table": "One row per GB renewable/storage project (from the DESNZ Renewable Energy "
                  "Planning Database), tagged with the region and local authority it falls in "
                  "via a spatial join. The authoritative project-level table.",
        "ref_id": "REPD reference id — unique identifier for the project.",
        "site_name": "Project/site name.",
        "operator": "Operator or applicant company.",
        "technology": "Generation/storage technology. Canonical values include 'Solar Photovoltaics', "
                      "'Wind Onshore', 'Wind Offshore', 'Battery', 'Hydrogen', 'Anaerobic Digestion', "
                      "'Biomass (dedicated)', 'Pumped Storage Hydroelectricity', 'Tidal Stream'.",
        "capacity_mw": "Installed electrical capacity in megawatts (MW).",
        "status": "Planning pipeline status. Canonical values: 'Operational', 'Under Construction', "
                  "'Awaiting Construction', 'Application Submitted', 'Application Refused', "
                  "'Appeal Refused', 'Abandoned', 'Planning Permission Expired', 'Decommissioned'.",
        "region_repd": "Region as recorded in REPD (free-text; prefer region_name from the spatial join).",
        "county": "County the project is in.",
        "postcode": "Project postcode.",
        "bng_easting": "British National Grid easting (EPSG:27700), metres.",
        "bng_northing": "British National Grid northing (EPSG:27700), metres.",
        "num_turbines": "Number of turbines (wind projects).",
        "turbine_capacity_mw": "Per-turbine capacity in MW (wind projects).",
        "solar_site_area_sqm": "Site area in square metres (solar projects).",
        "geom_bng": "Project location as a GEOMETRY point in British National Grid (EPSG:27700). "
                    "Use this for distance/proximity in metres.",
        "geom": "Project location as a GEOMETRY point in WGS84 (EPSG:4326, lon/lat). "
                "Use this as the source of truth for mapping and spatial joins.",
        "longitude": "Longitude (WGS84) derived from geom.",
        "latitude": "Latitude (WGS84) derived from geom.",
        "region_code": "ONS region code (e.g. E12000001) of the region the project falls in.",
        "region_name": "ONS region name (e.g. 'North East', 'Scotland' is not a region — England only). "
                       "Result of a point-in-polygon spatial join.",
        "lad_code": "ONS Local Authority District code the project falls in.",
        "lad_name": "ONS Local Authority District name the project falls in.",
    },
    "gold_region_capacity": {
        "_table": "Renewable capacity aggregated to the 9 ONS statistical regions of England, "
                  "with the region boundary GEOMETRY for choropleth mapping. One row per region.",
        "region_code": "ONS region code.",
        "region_name": "ONS region name.",
        "geom": "Region boundary as a GEOMETRY (MultiPolygon, WGS84/4326) for custom-geometry maps.",
        "project_count": "Number of projects in the region.",
        "total_capacity_mw": "Total installed capacity (MW) across all statuses in the region.",
        "operational_mw": "Capacity (MW) of operational projects in the region.",
        "solar_mw": "Solar PV capacity (MW) in the region.",
        "wind_mw": "Wind (onshore + offshore) capacity (MW) in the region.",
        "battery_mw": "Battery storage capacity (MW) in the region.",
    },
    "gold_h3_capacity": {
        "_table": "Renewable capacity aggregated to an H3 hexagonal mesh (resolution 6, ~36 km2 cells) "
                  "covering GB, with each hexagon's boundary GEOMETRY. One row per H3 cell.",
        "h3_cell": "H3 cell index (BIGINT) at resolution 6.",
        "h3_id": "H3 cell index as a STRING (hex id); the table is liquid-clustered on this.",
        "project_count": "Number of projects whose location falls in the cell.",
        "total_capacity_mw": "Total installed capacity (MW) in the cell across all statuses.",
        "operational_mw": "Capacity (MW) of operational projects in the cell.",
        "pipeline_mw": "Capacity (MW) not yet built (awaiting/under construction, application submitted).",
        "geom": "Hexagon boundary as a GEOMETRY (Polygon, WGS84/4326) for custom-geometry maps.",
    },
    "gold_h3_wind": {
        "_table": "Mean wind speed at 100 m hub height (Global Wind Atlas) reduced onto the same H3 "
                  "resolution-6 mesh, with each hexagon's boundary GEOMETRY. One row per H3 cell. "
                  "Covers a rectangle including offshore; join to land layers to restrict onshore.",
        "h3_cell": "H3 cell index (BIGINT) at resolution 6 — shared key with gold_h3_capacity.",
        "h3_id": "H3 cell index as a STRING.",
        "wind_speed_100m": "Mean wind speed at 100 m hub height, metres per second.",
        "geom": "Hexagon boundary as a GEOMETRY (Polygon, WGS84/4326).",
    },
    "gold_site_suitability": {
        "_table": "Per-H3-cell site-suitability score for new onshore wind generation across GB "
                  "(clipped to land), combining wind resource, proximity to existing grid/capacity, "
                  "and remaining headroom. One row per H3 cell. This is the planning output table.",
        "h3_cell": "H3 cell index (BIGINT), resolution 6.",
        "h3_id": "H3 cell index as a STRING; table is liquid-clustered on this.",
        "geom": "Hexagon boundary as a GEOMETRY (Polygon, WGS84/4326) for custom-geometry maps.",
        "wind_speed_100m": "Mean wind speed at 100 m (m/s) in the cell — the resource input.",
        "operational_mw": "Existing operational capacity (MW) in the cell — grid-proximity proxy.",
        "pipeline_mw": "Capacity (MW) already in the pipeline in the cell — headroom is the inverse.",
        "project_count": "Number of existing projects in the cell.",
        "score_resource": "0-100 sub-score: normalised wind resource (higher wind = higher).",
        "score_grid": "0-100 sub-score: proximity to existing operational capacity (nearer = higher).",
        "score_headroom": "0-100 sub-score: remaining headroom (less existing pipeline = higher).",
        "suitability_score": "0-100 overall weighted site-suitability score for new wind generation. "
                             "Higher is better. The default weighting is 50% resource, 30% grid, 20% headroom.",
    },
    "candidate_sites": {
        "_table": "Shortlisted candidate H3 cells saved by planners from the Site-Suitability app "
                  "(governed writeback target). One row per saved cell.",
        "h3_id": "H3 cell index (STRING) of the shortlisted cell.",
        "suitability_score": "Suitability score at the time of saving.",
        "wind_speed_100m": "Wind speed (m/s) of the cell.",
        "note": "Free-text note captured when the cell was shortlisted.",
        "saved_by": "Who saved it.",
        "saved_at": "When it was saved (UTC).",
        "geom": "Hexagon boundary GEOMETRY (Polygon, WGS84/4326).",
    },
}


def esc(s):
    return s.replace("'", "\\'")


for table, cols in COMMENTS.items():
    tbl = f"{CATALOG}.{SCHEMA}.{table}"
    if not spark.catalog.tableExists(tbl):
        print(f"  skip (missing): {table}")
        continue
    existing = {f.name for f in spark.table(tbl).schema.fields}
    for col, desc in cols.items():
        if col == "_table":
            spark.sql(f"COMMENT ON TABLE {tbl} IS '{esc(desc)}'")
        elif col in existing:
            spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN {col} COMMENT '{esc(desc)}'")
    print(f"  commented: {table}")

# COMMAND ----------

# MAGIC %md ## 2 · Primary & foreign keys
# MAGIC PK/FK constraints (informational, `NOT ENFORCED`) tell Genie how the tables relate —
# MAGIC the H3 cell is the shared key linking capacity ↔ wind ↔ suitability.

# COMMAND ----------

PK_FK = [
    "ALTER TABLE gold_region_capacity  ALTER COLUMN region_code SET NOT NULL",
    "ALTER TABLE gold_region_capacity  ADD CONSTRAINT pk_region PRIMARY KEY (region_code)",
    "ALTER TABLE gold_h3_capacity      ALTER COLUMN h3_id SET NOT NULL",
    "ALTER TABLE gold_h3_capacity      ADD CONSTRAINT pk_h3cap PRIMARY KEY (h3_id)",
    "ALTER TABLE gold_h3_wind          ALTER COLUMN h3_id SET NOT NULL",
    "ALTER TABLE gold_h3_wind          ADD CONSTRAINT pk_h3wind PRIMARY KEY (h3_id)",
    "ALTER TABLE gold_site_suitability ALTER COLUMN h3_id SET NOT NULL",
    "ALTER TABLE gold_site_suitability ADD CONSTRAINT pk_suit PRIMARY KEY (h3_id)",
    # suitability.h3_id references the capacity/wind cells
    "ALTER TABLE gold_site_suitability ADD CONSTRAINT fk_suit_cap "
    "FOREIGN KEY (h3_id) REFERENCES gold_h3_capacity(h3_id)",
]
for stmt in PK_FK:
    try:
        spark.sql(stmt)
    except Exception as e:  # noqa: BLE001 - constraint may already exist on re-run
        msg = str(e)
        if "already" in msg.lower() or "exists" in msg.lower():
            pass
        else:
            print("  note:", msg[:120])
print("  PK/FK applied")

# COMMAND ----------

# MAGIC %md ## 3 · Pre-joined spatial view — `gold_cell_planning`
# MAGIC The frequent join (capacity ⋈ wind ⋈ suitability on the shared H3 key) materialised once,
# MAGIC with the region label attached via the H3 centroid. Genie can answer most location
# MAGIC questions off this single spatially-aware view without composing `ST_`/H3 joins itself.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.gold_cell_planning
COMMENT 'Spatially-aware per-H3-cell planning view: suitability score + wind resource + existing
capacity + the ONS region each cell falls in. One row per onshore GB H3 cell. Use this for
location/region questions about where new wind capacity should go.'
AS
SELECT
  s.h3_id,
  s.h3_cell,
  s.geom,
  r.region_name,
  r.region_code,
  s.wind_speed_100m,
  s.operational_mw,
  s.pipeline_mw,
  s.project_count,
  s.score_resource,
  s.score_grid,
  s.score_headroom,
  s.suitability_score
FROM {CATALOG}.{SCHEMA}.gold_site_suitability s
LEFT JOIN {CATALOG}.{SCHEMA}.bronze_regions r
  ON ST_Contains(r.geom, ST_Centroid(s.geom))
""")

# Column comments on the view
VIEW_COLS = {
    "h3_id": "H3 cell id (STRING).",
    "region_name": "ONS region the cell's centroid falls in (England regions; NULL for Scotland/Wales/NI).",
    "wind_speed_100m": "Mean wind speed at 100 m (m/s).",
    "suitability_score": "0-100 site-suitability score for new wind generation (higher = better).",
    "operational_mw": "Existing operational capacity (MW) in the cell.",
    "pipeline_mw": "Pipeline capacity (MW) in the cell.",
    "geom": "Hexagon boundary GEOMETRY (Polygon, 4326).",
}
for col, desc in VIEW_COLS.items():
    try:
        spark.sql(f"ALTER VIEW {CATALOG}.{SCHEMA}.gold_cell_planning ALTER COLUMN {col} COMMENT '{esc(desc)}'")
    except Exception:  # noqa: BLE001
        pass

print("gold_cell_planning rows:", spark.table(f"{CATALOG}.{SCHEMA}.gold_cell_planning").count())
display(spark.sql(f"""
  SELECT region_name, count(*) cells, round(avg(suitability_score),1) avg_suit,
         round(avg(wind_speed_100m),1) avg_wind
  FROM {CATALOG}.{SCHEMA}.gold_cell_planning
  WHERE region_name IS NOT NULL
  GROUP BY region_name ORDER BY avg_suit DESC
"""))

# COMMAND ----------

# MAGIC %md ## Done
# MAGIC UC metadata, keys and a spatially-aware view are in place. The Genie space curation
# MAGIC (sample questions + example spatial SQL + join instructions) is applied by
# MAGIC `resources/genie/create_genie_space.sh`.
