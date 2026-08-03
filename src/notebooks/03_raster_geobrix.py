# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Raster — wind resource on the lakehouse with **geobrix**
# MAGIC
# MAGIC GIS teams often assume *raster* is the one thing that has to live in specialist software.
# MAGIC This notebook shows raster processing running natively on Databricks with
# MAGIC [**geobrix**](https://github.com/databrickslabs/geobrix) (the Databricks Labs successor to
# MAGIC Mosaic), reading a real **wind-speed-at-100 m** surface for Great Britain and reducing it
# MAGIC onto the *same H3 mesh* the vector notebook produced.
# MAGIC
# MAGIC The result: a resource value per hexagon that plugs straight into site-suitability scoring —
# MAGIC no desktop raster tools, no export/import.
# MAGIC
# MAGIC > **Tier:** lightweight (`databricks.labs.gbx.pyrx`), pure-Python/rasterio, runs on
# MAGIC > **Serverless** — no init script, no GDAL install. Heavyweight (Scala+GDAL) exists for
# MAGIC > classic clusters but we don't need it here.

# COMMAND ----------

dbutils.widgets.text("catalog", "geo_sme_emea_catalog", "Catalog")
dbutils.widgets.text("schema", "neso_sep", "Schema")
dbutils.widgets.text("raster_volume", "geo_raw", "Raw/raster volume")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = dbutils.widgets.get("raster_volume")
VOL_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
H3_RES = 6  # must match 02_vector_spatial

# COMMAND ----------

# MAGIC %md ## Install geobrix from the wheel staged in the Volume
# MAGIC `01_ingest` downloaded the wheel into `…/geo_raw/lib`. Installing from the Volume keeps
# MAGIC redeploys reproducible and works in locked-down workspaces with no public PyPI egress.

# COMMAND ----------

import glob

whl = sorted(glob.glob(f"{VOL_PATH}/lib/geobrix-*-py3-none-any.whl"))[-1]
print("installing", whl)

# COMMAND ----------

# MAGIC %pip install --quiet --no-deps rasterio pyproj
# MAGIC # geobrix[light] pulls rasterio/pyogrio/shapely; install the wheel from the Volume.

# COMMAND ----------

# Install the geobrix wheel (path resolved above). %pip needs a literal, so read it back.
# pydeck is added here too (for the inline H3 wind map) so a single restart covers both.
whl_path = sorted(glob.glob(f"/Volumes/{dbutils.widgets.get('catalog')}/{dbutils.widgets.get('schema')}/{dbutils.widgets.get('raster_volume')}/lib/geobrix-*-py3-none-any.whl"))[-1]
%pip install --quiet pydeck "geobrix[light] @ file://{whl_path}"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# Re-read widgets after Python restart
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = dbutils.widgets.get("raster_volume")
VOL_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
H3_RES = 6
spark.sql(f"USE {CATALOG}.{SCHEMA}")

from pyspark.sql import functions as F

# GeoBrix lightweight tier: register rst_* SQL functions + light raster readers.
from databricks.labs.gbx.pyrx import functions as rx
rx.register(spark)
from databricks.labs.gbx.ds.register import register as register_readers
register_readers(spark)
print("geobrix registered (lightweight tier)")

# COMMAND ----------

# MAGIC %md ## 1 · Read the wind-speed GeoTIFF
# MAGIC The `gtiff_gbx` reader splits the scene into ~32 MB in-memory sub-tiles (`sizeInMB`),
# MAGIC which keeps each Serverless task within memory. Each row is a raster *tile*.

# COMMAND ----------

wind_path = f"{VOL_PATH}/gbr_wind_speed_100m.tif"

df_tiles = (
    spark.read.format("gtiff_gbx")
    .option("sizeInMB", "32")
    .load(wind_path)
)
print("raster tiles:", df_tiles.count())
# Check the source CRS: gbx_rst_h3_tessellate interprets the raster as EPSG:4326, so if the
# source is projected (Global Wind Atlas ships a projected CRS) we MUST reproject first —
# otherwise the H3 cells land in the wrong place on the globe.
df_tiles.select(rx.rst_srid("tile").alias("srid")).distinct().show()

# COMMAND ----------

# MAGIC %md ## 2 · Reproject to EPSG:4326, then tessellate onto the H3 mesh
# MAGIC `gbx_rst_h3_tessellate` (a lightweight-tier **UDTF**, SQL `LATERAL`) interprets pixels as
# MAGIC lon/lat, so we `rst_transform` each tile to **4326** first. It then clips each tile to the
# MAGIC H3 cells it covers, yielding one sub-raster (`cellid`, `raster`, `metadata`) per cell.

# COMMAND ----------

# Reproject to WGS84 up front (no-op if already 4326), then tessellate.
df_4326 = df_tiles.filter(F.isnotnull("tile")).withColumn("tile", rx.rst_transform("tile", F.lit(4326)))
df_4326.filter(F.isnotnull("tile")).createOrReplaceTempView("wind_tiles")

df_cells = spark.sql(f"""
  SELECT
    t.cellid AS h3_cell,
    named_struct('cellid', t.cellid, 'raster', t.raster, 'metadata', t.metadata) AS tile
  FROM wind_tiles s,
  LATERAL gbx_rst_h3_tessellate(s.tile, {H3_RES}) t
""")
print("tessellated cell-tiles:", df_cells.count())

# COMMAND ----------

# MAGIC %md ## 3 · Reduce each cell's raster to a mean wind speed
# MAGIC `rst_apply` is the lightweight-tier escape hatch: it hands each tile to a Python function
# MAGIC as a rasterio dataset. We take the band-1 mean per cell-tile, average across tiles so each
# MAGIC H3 cell has one value, and materialise the hexagon boundary as `GEOMETRY` for mapping.

# COMMAND ----------

from databricks.labs.gbx.pyrx.functions import rst_apply


def _band1_mean(dataset):
    try:
        return float(dataset.statistics(bidx=1).mean)
    except Exception:  # noqa: BLE001 - empty / all-nodata tiles
        return None


df_measure = (
    df_cells.withColumn("cell_mean", rst_apply("tile", _band1_mean))
    .where("cell_mean IS NOT NULL AND cell_mean > 0")
)
df_measure.createOrReplaceTempView("wind_cell_means")

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.gold_h3_wind AS
SELECT
  h3_cell,
  h3_h3tostring(h3_cell)                                       AS h3_id,
  round(avg(cell_mean), 2)                                     AS wind_speed_100m,
  ST_SetSRID(ST_GeomFromWKB(h3_boundaryaswkb(h3_cell)), 4326)  AS geom
FROM wind_cell_means
GROUP BY h3_cell
""")

n = spark.table(f"{CATALOG}.{SCHEMA}.gold_h3_wind").count()
print("gold_h3_wind cells:", n)
display(spark.sql(f"""
  SELECT h3_id, wind_speed_100m FROM {CATALOG}.{SCHEMA}.gold_h3_wind
  ORDER BY wind_speed_100m DESC LIMIT 10
"""))

# COMMAND ----------

# MAGIC %md ## 4 · Visualise the raster — inline, with geobrix VizX
# MAGIC `geobrix.vizx.plot_raster` renders a raster tile straight in the notebook (matplotlib,
# MAGIC fully offline — no basemap tiles, no token). This is the raw wind-speed surface that GIS
# MAGIC teams assume needs desktop software — shown here on the lakehouse.

# COMMAND ----------

try:
    from databricks.labs.gbx.vizx import plot_raster
    # grab one representative reprojected tile and render its raster bytes
    tile_row = df_4326.select("tile").first()
    if tile_row and tile_row["tile"] is not None:
        plot_raster(tile_row["tile"]["raster"], fig_w=11, fig_h=8)
    else:
        print("no tile available to plot")
except Exception as e:  # noqa: BLE001 - vizx is optional eye-candy, don't fail the job
    print("vizx raster plot skipped:", type(e).__name__, str(e)[:120])

# COMMAND ----------

# MAGIC %md ### Wind resource on the H3 mesh (deck.gl)
# MAGIC The per-cell mean wind speed, as an interactive H3 choropleth — the same grid the
# MAGIC capacity data lives on, so resource and build-out line up cell-for-cell.

# COMMAND ----------

try:
    import pydeck as pdk

    wind_pdf = spark.sql(f"""
      SELECT h3_id, wind_speed_100m FROM {CATALOG}.{SCHEMA}.gold_h3_wind
    """).toPandas()

    wind_pdf = wind_pdf.dropna(subset=["wind_speed_100m"])
    _wmin, _wmax = wind_pdf["wind_speed_100m"].min(), wind_pdf["wind_speed_100m"].max()
    _rng = max(_wmax - _wmin, 0.1)

    # low wind = deep slate, high wind = coral (matches the app legend)
    def _wind_fill(v):
        t = (v - _wmin) / _rng
        return [int(58 + 197 * t), int(74 + 21 * t), int(82 - 12 * t), 200]

    wind_pdf["fill"] = wind_pdf["wind_speed_100m"].apply(_wind_fill)
    layer = pdk.Layer(
        "H3HexagonLayer", wind_pdf, get_hexagon="h3_id", get_fill_color="fill",
        pickable=True, extruded=False, stroked=False,
    )
    view = pdk.ViewState(latitude=54.5, longitude=-2.5, zoom=4.6)
    deck = pdk.Deck(
        layers=[layer], initial_view_state=view, map_provider="carto", map_style="light",
        tooltip={"text": "Wind speed: {wind_speed_100m} m/s"},
    )
    displayHTML(deck.to_html(as_string=True, notebook_display=False))
except Exception as e:  # noqa: BLE001
    print("pydeck wind map skipped:", type(e).__name__, str(e)[:120])

# COMMAND ----------

# MAGIC %md ## Output
# MAGIC - `gold_h3_wind` — mean wind speed (100 m) per H3 cell, with hexagon geometry.
# MAGIC
# MAGIC This shares the H3 grid with `gold_h3_capacity`, so the suitability notebook can join
# MAGIC resource ↔ existing capacity ↔ constraints on a single key. Next: `04_suitability`.
