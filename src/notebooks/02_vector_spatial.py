# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Vector spatial — native `ST_` + H3, no GIS desktop required
# MAGIC
# MAGIC This is the heart of the "shift-left" story. Everything below is the kind of work
# MAGIC that is normally sent to a GIS desktop / server (or an FME workflow):
# MAGIC
# MAGIC - **Point-in-polygon** — tag every project with its region & local authority (spatial join)
# MAGIC - **Proximity / distance** — nearest-grid distance in metres (British National Grid)
# MAGIC - **H3 hexagonal aggregation** — the exact operation GIS teams say is *slow* on the desktop
# MAGIC - **Hotspot / density** — where is capacity concentrating
# MAGIC
# MAGIC It runs as **SQL on serverless** — no cluster to babysit, spatial joins auto-indexed
# MAGIC (~17× faster than legacy Spark), and the results are governed Delta tables anyone can query.
# MAGIC
# MAGIC > **Design note on CRS:** we do all *metric* work (distances, buffers) in **EPSG:27700
# MAGIC > (British National Grid)** where units are true metres, and keep an **EPSG:4326** copy
# MAGIC > (`geom`) purely for rendering in AI/BI maps, which require WGS84.

# COMMAND ----------

dbutils.widgets.text("catalog", "geo_sme_emea_catalog", "Catalog")
dbutils.widgets.text("schema", "neso_sep", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
spark.sql(f"USE {CATALOG}.{SCHEMA}")

# H3 resolution 6 ≈ 36 km² per hex (≈3.2 km edge): a sensible strategic-planning mesh for GB.
# Resolution 7 ≈ 5 km² if you want finer. Kept as a variable so it's easy to change live.
H3_RES = 6

# COMMAND ----------

# MAGIC %md ## 1 · Spatial join — tag each project with its region (point-in-polygon)
# MAGIC A classic GIS "identity"/"spatial join". In Databricks it's just a SQL join with a
# MAGIC spatial predicate — and the optimizer adds a spatial index automatically.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.silver_projects_located AS
SELECT
  p.*,
  r.region_code,
  r.region_name,
  l.lad_code,
  l.lad_name
FROM {CATALOG}.{SCHEMA}.bronze_repd_projects p
LEFT JOIN {CATALOG}.{SCHEMA}.bronze_regions r
  ON ST_Contains(r.geom, p.geom)
LEFT JOIN {CATALOG}.{SCHEMA}.bronze_local_authorities l
  ON ST_Contains(l.geom, p.geom)
""")

display(spark.sql(f"""
  SELECT region_name, count(*) AS projects, round(sum(capacity_mw),0) AS total_mw
  FROM {CATALOG}.{SCHEMA}.silver_projects_located
  WHERE region_name IS NOT NULL
  GROUP BY region_name ORDER BY total_mw DESC
"""))

# COMMAND ----------

# MAGIC %md ## 2 · Proximity — distance to the nearest existing operational site (metres)
# MAGIC A cornerstone of *site suitability* ("is there existing grid/generation nearby?").
# MAGIC We compute, for every pipeline project, the distance in metres to the nearest
# MAGIC **operational** project of any technology, using British National Grid geometry.
# MAGIC
# MAGIC `ST_DWithin` pre-filters candidate pairs to a search radius (so the join stays cheap),
# MAGIC then `ST_Distance` gives the exact metres. Both operate on 27700 geometry.

# COMMAND ----------

SEARCH_RADIUS_M = 30000  # only consider "nearby" operational sites within 30 km

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.silver_proximity AS
WITH operational AS (
  SELECT ref_id, geom_bng FROM {CATALOG}.{SCHEMA}.silver_projects_located
  WHERE status = 'Operational'
)
SELECT
  p.ref_id,
  min(ST_Distance(p.geom_bng, o.geom_bng)) AS nearest_operational_m
FROM {CATALOG}.{SCHEMA}.silver_projects_located p
JOIN operational o
  ON p.ref_id <> o.ref_id
  AND ST_DWithin(p.geom_bng, o.geom_bng, {SEARCH_RADIUS_M})
GROUP BY p.ref_id
""")

display(spark.sql(f"""
  SELECT round(nearest_operational_m/1000, 1) AS nearest_km, count(*) AS projects
  FROM {CATALOG}.{SCHEMA}.silver_proximity
  GROUP BY nearest_km ORDER BY nearest_km LIMIT 15
"""))

# COMMAND ----------

# MAGIC %md ## 3 · H3 hexagonal aggregation — the operation GIS teams say is *slow*
# MAGIC We assign every project to an H3 cell and roll up capacity by cell. This is the
# MAGIC "hexagonal mesh aggregation" that takes minutes-to-hours in a GIS desktop; here it's
# MAGIC a `GROUP BY` over a generated column, and the hex boundary is materialised as a
# MAGIC `GEOMETRY` so AI/BI can render it directly as a choropleth.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.gold_h3_capacity AS
WITH celled AS (
  SELECT
    h3_longlatash3(longitude, latitude, {H3_RES}) AS h3_cell,
    technology,
    capacity_mw,
    status
  FROM {CATALOG}.{SCHEMA}.silver_projects_located
)
SELECT
  h3_cell,
  h3_h3tostring(h3_cell)                                   AS h3_id,
  count(*)                                                 AS project_count,
  round(sum(capacity_mw), 1)                               AS total_capacity_mw,
  round(sum(CASE WHEN status = 'Operational' THEN capacity_mw ELSE 0 END), 1) AS operational_mw,
  round(sum(CASE WHEN status IN ('Awaiting Construction','Under Construction','Application Submitted')
                 THEN capacity_mw ELSE 0 END), 1)          AS pipeline_mw,
  -- Materialise the hexagon boundary as a GEOMETRY(4326) polygon for AI/BI custom-geometry maps
  ST_SetSRID(ST_GeomFromWKB(h3_boundaryaswkb(h3_cell)), 4326) AS geom
FROM celled
GROUP BY h3_cell
""")

# Liquid Clustering on the H3 id => data skipping for map viewport / drill-down queries.
spark.sql(f"ALTER TABLE {CATALOG}.{SCHEMA}.gold_h3_capacity CLUSTER BY (h3_id)")

print("gold_h3_capacity cells:", spark.table(f"{CATALOG}.{SCHEMA}.gold_h3_capacity").count())
display(spark.sql(f"""
  SELECT h3_id, project_count, total_capacity_mw, pipeline_mw
  FROM {CATALOG}.{SCHEMA}.gold_h3_capacity
  ORDER BY total_capacity_mw DESC LIMIT 10
"""))

# COMMAND ----------

# MAGIC %md ## 4 · Region roll-up with geometry (for the region choropleth)
# MAGIC One row per region, capacity aggregated, boundary geometry carried through with `first()`
# MAGIC (you can't `GROUP BY` a geometry column — this is the AI/BI-friendly shape).

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.gold_region_capacity AS
SELECT
  r.region_code,
  r.region_name,
  first(r.geom) AS geom,
  count(p.ref_id)                                             AS project_count,
  round(sum(p.capacity_mw), 1)                                AS total_capacity_mw,
  round(sum(CASE WHEN p.status='Operational' THEN p.capacity_mw ELSE 0 END),1) AS operational_mw,
  round(sum(CASE WHEN p.technology='Solar Photovoltaics' THEN p.capacity_mw ELSE 0 END),1) AS solar_mw,
  round(sum(CASE WHEN p.technology LIKE 'Wind%' THEN p.capacity_mw ELSE 0 END),1) AS wind_mw,
  round(sum(CASE WHEN p.technology='Battery' THEN p.capacity_mw ELSE 0 END),1) AS battery_mw
FROM {CATALOG}.{SCHEMA}.bronze_regions r
LEFT JOIN {CATALOG}.{SCHEMA}.silver_projects_located p USING (region_code)
GROUP BY r.region_code, r.region_name
""")

display(spark.table(f"{CATALOG}.{SCHEMA}.gold_region_capacity").drop("geom"))

# COMMAND ----------

# MAGIC %md ## Outputs
# MAGIC - `silver_projects_located` — every project tagged with region + LAD
# MAGIC - `silver_proximity` — nearest operational site (metres) per project
# MAGIC - `gold_h3_capacity` — H3 hex mesh with capacity + hexagon geometry (Liquid Clustered)
# MAGIC - `gold_region_capacity` — per-region capacity with boundary geometry
# MAGIC
# MAGIC Next: `03_raster_geobrix` adds a raster resource layer on the same H3 mesh.
