# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Site suitability — fuse vector + raster into a planning score
# MAGIC
# MAGIC This is where the layers come together into something a planner actually asks for:
# MAGIC **"where should the next wind sites go?"** For every H3 cell we combine
# MAGIC
# MAGIC 1. **Resource** — mean wind speed at 100 m (`gold_h3_wind`, from the raster)
# MAGIC 2. **Grid/existing infrastructure** — nearby operational capacity (`gold_h3_capacity`)
# MAGIC 3. **Headroom** — cells that aren't already saturated with pipeline capacity
# MAGIC
# MAGIC into a transparent, weighted **suitability score (0–100)**. The weights are parameters,
# MAGIC so in the demo (and in the App) you can move them live and watch the map re-rank.
# MAGIC
# MAGIC > This is the "multi-criteria site suitability" workflow that GIS teams flag as a core
# MAGIC > ArcGIS use case — done here as governed SQL, reproducible and explainable.

# COMMAND ----------

dbutils.widgets.text("catalog", "geo_sme_emea_catalog", "Catalog")
dbutils.widgets.text("schema", "neso_sep", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
spark.sql(f"USE {CATALOG}.{SCHEMA}")
from pyspark.sql import functions as F

# Default scoring weights (must sum to ~1.0). Exposed so they can be tuned live.
W_RESOURCE = 0.5   # higher wind speed = better
W_GRID = 0.3       # closer to existing operational capacity = better (cheaper connection)
W_HEADROOM = 0.2   # less existing pipeline already there = more headroom

# COMMAND ----------

# MAGIC %md ## Resolve the wind layer (with graceful fallback)
# MAGIC The suitability score is driven by the H3 wind resource from the raster step. If that
# MAGIC step was skipped (e.g. the wind raster wasn't available), we fall back to a neutral wind
# MAGIC layer over the capacity cells so the rest of the demo — grid + headroom scoring, the
# MAGIC dashboard, Genie and the app — still works end to end.

# COMMAND ----------

wind_exists = spark.catalog.tableExists(f"{CATALOG}.{SCHEMA}.gold_h3_wind")
if wind_exists and spark.table(f"{CATALOG}.{SCHEMA}.gold_h3_wind").count() > 0:
    WIND_SRC = f"{CATALOG}.{SCHEMA}.gold_h3_wind"
    print("using raster-derived wind layer:", WIND_SRC)
else:
    print("gold_h3_wind missing/empty — building neutral wind fallback from capacity cells")
    spark.sql(f"""
      CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}._wind_fallback AS
      SELECT h3_cell, h3_id, CAST(6.0 AS DOUBLE) AS wind_speed_100m, geom
      FROM {CATALOG}.{SCHEMA}.gold_h3_capacity
    """)
    WIND_SRC = f"{CATALOG}.{SCHEMA}._wind_fallback"

# COMMAND ----------

# MAGIC %md ## Build the per-cell feature table
# MAGIC The wind raster covers a rectangle that includes open sea, so we first **clip to onshore
# MAGIC GB** with a spatial join against the region boundaries (this demo is about onshore siting).
# MAGIC Then we join wind resource with capacity on the shared H3 key and derive a normalised
# MAGIC 0–1 sub-score per criterion (min–max scaled across GB), and the weighted total.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.gold_site_suitability AS
WITH onshore AS (
  -- keep only wind cells that fall on UK land (drop the offshore/ocean rectangle).
  -- Local Authority Districts cover all of GB + NI (regions are England-only).
  -- A cell can touch several LADs, so group by the cell to dedup (DISTINCT isn't
  -- allowed on GEOMETRY columns — carry geom through with first()).
  SELECT w.h3_cell, first(w.h3_id) AS h3_id, first(w.geom) AS geom,
         first(w.wind_speed_100m) AS wind_speed_100m
  FROM {WIND_SRC} w
  JOIN {CATALOG}.{SCHEMA}.bronze_local_authorities l
    ON ST_Intersects(l.geom, w.geom)
  GROUP BY w.h3_cell
),
base AS (
  SELECT
    w.h3_cell,
    w.h3_id,
    w.geom,
    w.wind_speed_100m,
    coalesce(c.operational_mw, 0)  AS operational_mw,
    coalesce(c.pipeline_mw, 0)     AS pipeline_mw,
    coalesce(c.project_count, 0)   AS project_count
  FROM onshore w
  LEFT JOIN {CATALOG}.{SCHEMA}.gold_h3_capacity c USING (h3_cell)
),
bounds AS (
  SELECT
    min(wind_speed_100m) AS min_wind, max(wind_speed_100m) AS max_wind,
    max(operational_mw)  AS max_op,   max(pipeline_mw)     AS max_pipe
  FROM base
),
scored AS (
  SELECT
    b.*,
    -- resource: normalised wind speed
    (b.wind_speed_100m - x.min_wind) / nullif(x.max_wind - x.min_wind, 0)            AS s_resource,
    -- grid proximity proxy: presence of nearby operational capacity (log-damped, normalised)
    ln(1 + b.operational_mw) / nullif(ln(1 + x.max_op), 0)                           AS s_grid,
    -- headroom: inverse of existing pipeline saturation
    1 - (ln(1 + b.pipeline_mw) / nullif(ln(1 + x.max_pipe), 0))                      AS s_headroom
  FROM base b CROSS JOIN bounds x
)
SELECT
  h3_cell, h3_id, geom,
  wind_speed_100m, operational_mw, pipeline_mw, project_count,
  round(100 * coalesce(s_resource,0), 1)  AS score_resource,
  round(100 * coalesce(s_grid,0), 1)      AS score_grid,
  round(100 * coalesce(s_headroom,0), 1)  AS score_headroom,
  round(100 * (
      {W_RESOURCE} * coalesce(s_resource, 0)
    + {W_GRID}     * coalesce(s_grid, 0)
    + {W_HEADROOM} * coalesce(s_headroom, 0)
  ), 1) AS suitability_score
FROM scored
""")

spark.sql(f"ALTER TABLE {CATALOG}.{SCHEMA}.gold_site_suitability CLUSTER BY (h3_id)")

n = spark.table(f"{CATALOG}.{SCHEMA}.gold_site_suitability").count()
print("gold_site_suitability cells:", n)
display(spark.sql(f"""
  SELECT h3_id, wind_speed_100m, operational_mw, pipeline_mw,
         score_resource, score_grid, score_headroom, suitability_score
  FROM {CATALOG}.{SCHEMA}.gold_site_suitability
  ORDER BY suitability_score DESC LIMIT 15
"""))

# COMMAND ----------

# MAGIC %md ## The payoff map — where should new wind go? (deck.gl)
# MAGIC The suitability score per H3 cell, as an interactive choropleth over GB. This is the same
# MAGIC surface the Site-Suitability app serves — here it's one notebook cell. Darker → higher suitability.

# COMMAND ----------

# MAGIC %pip install --quiet pydeck

# COMMAND ----------

# Restart so pydeck is importable (no-op cost in the job; makes interactive runs just work),
# then re-establish context — the suitability table is already in Unity Catalog.
dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalog", "geo_sme_emea_catalog", "Catalog")
dbutils.widgets.text("schema", "neso_sep", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

# COMMAND ----------

import pydeck as pdk

suit_pdf = spark.sql(f"""
  SELECT h3_id, suitability_score, wind_speed_100m, operational_mw, pipeline_mw
  FROM {CATALOG}.{SCHEMA}.gold_site_suitability
""").toPandas()

suit_pdf["suitability_score"] = suit_pdf["suitability_score"].fillna(0)


# score 0-100 -> slate→blue→green→amber→coral (matches the app's legend)
def _ramp(s):
    stops = [(58, 74, 82), (34, 114, 180), (0, 169, 114), (255, 171, 0), (255, 95, 70)]
    t = max(0.0, min(1.0, (s or 0) / 100.0)) * (len(stops) - 1)
    i = int(t); f = t - i; a = stops[i]; b = stops[min(i + 1, len(stops) - 1)]
    return [int(a[0] + (b[0] - a[0]) * f), int(a[1] + (b[1] - a[1]) * f),
            int(a[2] + (b[2] - a[2]) * f), 205]

suit_pdf["fill"] = suit_pdf["suitability_score"].apply(_ramp)

suit_layer = pdk.Layer(
    "H3HexagonLayer", suit_pdf, get_hexagon="h3_id", get_fill_color="fill",
    pickable=True, extruded=False, stroked=False,
)
view = pdk.ViewState(latitude=54.5, longitude=-2.5, zoom=4.6)
deck = pdk.Deck(
    layers=[suit_layer], initial_view_state=view, map_provider="carto", map_style="light",
    tooltip={"text": "Suitability: {suitability_score}\nWind: {wind_speed_100m} m/s\n"
                     "Operational: {operational_mw} MW\nPipeline: {pipeline_mw} MW"},
)
displayHTML(deck.to_html(as_string=True, notebook_display=False))

# COMMAND ----------

# MAGIC %md ## Candidate shortlist table (for the App writeback)
# MAGIC The App lets a planner save chosen cells. We create the empty, governed target table here
# MAGIC so the schema is owned by the pipeline and the App only ever appends rows.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.candidate_sites (
  h3_id STRING,
  suitability_score DOUBLE,
  wind_speed_100m DOUBLE,
  note STRING,
  saved_by STRING,
  saved_at TIMESTAMP,
  geom GEOMETRY(4326)
)
""")
print("candidate_sites ready (empty target for App writeback).")

# COMMAND ----------

# MAGIC %md ## Outputs
# MAGIC - `gold_site_suitability` — per-H3-cell suitability score + component sub-scores + geometry
# MAGIC - `candidate_sites` — empty governed table the App writes shortlisted cells into
# MAGIC
# MAGIC These power the AI/BI dashboard, the Genie space, and the site-suitability App.
