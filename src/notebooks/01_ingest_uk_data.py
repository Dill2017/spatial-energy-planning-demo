# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingest — public UK energy + boundary data
# MAGIC
# MAGIC **What this does:** downloads everything the demo needs, straight from public
# MAGIC government sources, and lands it in Unity Catalog. Nothing is pre-baked — run this
# MAGIC notebook in any workspace and you get the identical demo.
# MAGIC
# MAGIC | Source | What it is | Why it matters |
# MAGIC |---|---|---|
# MAGIC | **REPD** — Renewable Energy Planning Database (DESNZ) | Every utility-scale renewable/storage project in GB: location (British National Grid eastings/northings), technology, capacity (MW), planning status | The real "where is generation being built" dataset that strategic spatial energy planning is about |
# MAGIC | **ONS Regions (Dec 2023)** | Official boundaries of the 9 English regions (`GEOMETRY` polygons) | Custom-geometry choropleths + point-in-region aggregation |
# MAGIC | **ONS Local Authority Districts (Dec 2023)** | ~360 LAD boundaries | Finer-grained regional roll-ups (the "bottom-up" RESP view) |
# MAGIC
# MAGIC All three are **open data** (Open Government Licence). This notebook is the *bronze*
# MAGIC layer: land raw, cast types, attach geometry. Downstream notebooks do the spatial work.
# MAGIC
# MAGIC > Databricks capability on show: **Unity Catalog** (governed catalog/schema/volume),
# MAGIC > **Volumes** (governed file storage), and native **`GEOMETRY` / `ST_` functions**
# MAGIC > (GA in DBR 18) to turn coordinates and GeoJSON into real spatial types.

# COMMAND ----------

# MAGIC %md ## Parameters
# MAGIC The job passes `catalog`, `schema`, `raster_volume`. Defaults let the notebook run standalone too.

# COMMAND ----------

dbutils.widgets.text("catalog", "geo_sme_emea_catalog", "Catalog")
dbutils.widgets.text("schema", "neso_sep", "Schema")
dbutils.widgets.text("raster_volume", "geo_raw", "Raw/raster volume")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = dbutils.widgets.get("raster_volume")

# The catalog is expected to already exist (a deploy prerequisite — see README).
# We do NOT create it here: on accounts using Default Storage a bare CREATE CATALOG
# needs an explicit MANAGED LOCATION, and the bundle owns the schema + volume anyway.
assert spark.catalog.databaseExists  # sanity: Spark session live
try:
    spark.sql(f"DESCRIBE CATALOG {CATALOG}")
except Exception as e:
    raise RuntimeError(
        f"Catalog '{CATALOG}' not found. Create it once (Catalog Explorer or "
        f"`CREATE CATALOG {CATALOG}`) before deploying, then re-run."
    ) from e

# Schema + volume are declared as bundle resources, but create-if-missing here too
# so the notebook is runnable standalone.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
spark.sql(f"USE {CATALOG}.{SCHEMA}")

VOL_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
print(f"Landing raw files in {VOL_PATH}")

# COMMAND ----------

# MAGIC %md ## Source URLs
# MAGIC Pinned to current published extracts. If a URL 404s in future, update these two constants —
# MAGIC the REPD quarterly extract link is on the gov.uk publication page, and the ONS layers are on
# MAGIC the ONS Open Geography Portal (ArcGIS FeatureServer, `f=geojson`).

# COMMAND ----------

import os
import time
import urllib.request
import shutil


def _content_length(url):
    """HEAD-ish probe for total size + range support. Returns (size_or_None, accepts_ranges)."""
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}, method="HEAD")
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            cl = r.headers.get("Content-Length")
            ar = (r.headers.get("Accept-Ranges") or "").lower() == "bytes"
            return (int(cl) if cl else None), ar
    except Exception:
        return None, False


def download(url, dest, min_bytes=1000, retries=6, window=8 * 1024 * 1024):
    """Robustly download a (possibly large, possibly flaky) URL to a local path.

    Large gov/open-data endpoints here truncate the HTTPS stream mid-transfer
    (IncompleteRead). Strategy: prefer resumable HTTP Range requests in `window`-sized
    chunks so a dropped connection only loses one window and we resume from the byte
    offset we already have. Falls back to a single streamed GET if ranges aren't
    supported. Skips if a complete file already exists.
    """
    # Skip if a plausibly-complete file already exists. We trust min_bytes here rather
    # than a HEAD Content-Length: some dynamic endpoints report a different (larger)
    # size to cloud egress than the bytes actually delivered, which would wrongly force
    # a re-download of a correctly pre-staged file.
    if os.path.exists(dest) and os.path.getsize(dest) >= min_bytes:
        print(f"  exists, skipping: {dest} ({os.path.getsize(dest):,} bytes)")
        return dest
    total, accepts_ranges = _content_length(url)

    # --- Path A: resumable Range download ---
    if accepts_ranges and total:
        have = os.path.getsize(dest) if os.path.exists(dest) else 0
        with open(dest, "ab") as f:
            while have < total:
                end = min(have + window - 1, total - 1)
                ok = False
                for attempt in range(1, retries + 1):
                    try:
                        req = urllib.request.Request(
                            url,
                            headers={"User-Agent": "Mozilla/5.0", "Range": f"bytes={have}-{end}"},
                        )
                        with urllib.request.urlopen(req, timeout=120) as r:
                            chunk = r.read()
                        f.write(chunk)
                        f.flush()
                        have += len(chunk)
                        ok = True
                        break
                    except Exception as e:  # noqa: BLE001
                        print(f"    window {have}-{end} attempt {attempt}/{retries}: {type(e).__name__}")
                        time.sleep(2 * attempt)
                if not ok:
                    raise RuntimeError(f"range download stalled at byte {have} of {total}: {url}")
        size = os.path.getsize(dest)
        print(f"  downloaded {dest} ({size:,} bytes, resumable)")
        return dest

    # --- Path B: single streamed GET with whole-file retry ---
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=300) as r, open(dest, "wb") as f:
                shutil.copyfileobj(r, f, length=1024 * 1024)
            size = os.path.getsize(dest)
            if size < min_bytes:
                raise IOError(f"downloaded file too small ({size} bytes)")
            print(f"  downloaded {dest} ({size:,} bytes)")
            return dest
        except Exception as e:  # noqa: BLE001
            last_err = e
            print(f"  attempt {attempt}/{retries} failed: {type(e).__name__}: {e}")
            if os.path.exists(dest):
                os.remove(dest)
            time.sleep(3 * attempt)
    raise RuntimeError(f"download failed after {retries} attempts: {url}") from last_err


REPD_CSV_URL = (
    "https://assets.publishing.service.gov.uk/media/"
    "69fc56908cc72d2f863ea58d/REPD_publication_Q1_2026.csv"
)

# ONS Open Geography Portal FeatureServer query endpoints (GeoJSON, WGS84).
# We use the *ultra-generalised* (BUC) boundary layers: geometry is simplified for
# web mapping, so pages are small (~0.5 MB) and never truncate — ideal for choropleths.
# (The full-resolution BFC layers return huge pages that intermittently fail to stream.)
ONS_REGIONS_URL = (
    "https://services1.arcgis.com/ESMARspQHYMw9BZ9/arcgis/rest/services/"
    "Regions_December_2023_Boundaries_EN_BUC/FeatureServer/0/query"
)
ONS_LAD_URL = (
    "https://services1.arcgis.com/ESMARspQHYMw9BZ9/arcgis/rest/services/"
    "Local_Authority_Districts_December_2023_Boundaries_UK_BUC/FeatureServer/0/query"
)

# COMMAND ----------

# MAGIC %md ## 1 · REPD — renewable & storage projects
# MAGIC Download the CSV to the Volume, then read it. The file is Windows-1252 encoded (a gov.uk
# MAGIC quirk) and coordinates are **British National Grid** (EPSG:27700) eastings/northings.

# COMMAND ----------

repd_local = f"{VOL_PATH}/repd_publication.csv"
download(REPD_CSV_URL, repd_local, min_bytes=1_000_000)  # ~5 MB CSV

# COMMAND ----------

from pyspark.sql import functions as F

repd_raw = (
    spark.read.format("csv")
    .option("header", True)
    .option("encoding", "windows-1252")
    .option("multiLine", True)
    .option("escape", '"')
    .load(repd_local)
)

# Normalise the columns we care about; keep names business-friendly.
repd = (
    repd_raw.select(
        F.col("`Ref ID`").alias("ref_id"),
        F.col("`Site Name`").alias("site_name"),
        F.col("`Operator (or Applicant)`").alias("operator"),
        F.col("`Technology Type`").alias("technology"),
        F.col("`Storage Type`").alias("storage_type"),
        # Numeric fields in this gov CSV can carry thousands-separators and stray
        # whitespace; strip non-numeric chars then try_cast so bad values -> NULL.
        F.expr("try_cast(regexp_replace(`Installed Capacity (MWelec)`, '[^0-9.\\\\-]', '') AS DOUBLE)").alias("capacity_mw"),
        F.col("`Development Status (short)`").alias("status"),
        F.col("`Region`").alias("region_repd"),
        F.col("`County`").alias("county"),
        F.col("`Country`").alias("country"),
        F.col("`Post Code`").alias("postcode"),
        # British National Grid eastings/northings (may contain commas / trailing spaces)
        F.expr("try_cast(regexp_replace(`X-coordinate`, '[^0-9.\\\\-]', '') AS DOUBLE)").alias("bng_easting"),
        F.expr("try_cast(regexp_replace(`Y-coordinate`, '[^0-9.\\\\-]', '') AS DOUBLE)").alias("bng_northing"),
        F.expr("try_cast(`No. of Turbines` AS INT)").alias("num_turbines"),
        F.expr("try_cast(regexp_replace(`Turbine Capacity (MW)`, '[^0-9.\\\\-]', '') AS DOUBLE)").alias("turbine_capacity_mw"),
        F.expr("try_cast(regexp_replace(`Solar Site Area (sqm)`, '[^0-9.\\\\-]', '') AS DOUBLE)").alias("solar_site_area_sqm"),
    )
    # Keep only rows we can place on a map inside GB.
    .filter(F.col("bng_easting").isNotNull() & F.col("bng_northing").isNotNull())
    .filter((F.col("bng_easting").between(0, 800000)) & (F.col("bng_northing").between(0, 1300000)))
)

# Build geometry: BNG point -> reproject to WGS84 (4326) for mapping + a native BNG point too.
repd = (
    repd.withColumn("geom_bng", F.expr("ST_Point(bng_easting, bng_northing, 27700)"))
    .withColumn("geom", F.expr("ST_Transform(geom_bng, 4326)"))
    .withColumn("longitude", F.expr("ST_X(geom)"))
    .withColumn("latitude", F.expr("ST_Y(geom)"))
)

(
    repd.write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.bronze_repd_projects")
)
print("bronze_repd_projects rows:", spark.table(f"{CATALOG}.{SCHEMA}.bronze_repd_projects").count())

# COMMAND ----------

# MAGIC %md ## 2 · ONS boundaries — regions & local authorities
# MAGIC The FeatureServer paginates (max ~2k features/response), so page through with
# MAGIC `resultOffset`. We store the raw GeoJSON geometry as a WKB `GEOMETRY(4326)` column.

# COMMAND ----------

import json


def fetch_geojson_features(base_url, page_size=200, retries=5):
    """Page through an ArcGIS FeatureServer query endpoint, returning all GeoJSON features.

    Full-resolution (BFC) boundary layers return very large pages that can truncate
    mid-stream (IncompleteRead). We keep pages small and retry each page, reading the
    body in chunks so a partial read is retried rather than fatal.
    """
    features, offset = [], 0
    while True:
        params = (
            f"?where=1%3D1&outFields=*&outSR=4326&f=geojson"
            f"&resultRecordCount={page_size}&resultOffset={offset}"
        )
        payload = None
        for attempt in range(1, retries + 1):
            try:
                req = urllib.request.Request(base_url + params, headers={"User-Agent": "Mozilla/5.0"})
                with urllib.request.urlopen(req, timeout=180) as r:
                    buf = bytearray()
                    while True:
                        chunk = r.read(1024 * 256)
                        if not chunk:
                            break
                        buf.extend(chunk)
                payload = json.loads(bytes(buf))
                break
            except Exception as e:  # noqa: BLE001 - retry transient stream truncation
                print(f"    ONS page offset={offset} attempt {attempt}/{retries}: {type(e).__name__}")
                time.sleep(2 * attempt)
        if payload is None:
            raise RuntimeError(f"ONS FeatureServer page failed at offset {offset}: {base_url}")
        batch = payload.get("features", [])
        features.extend(batch)
        if len(batch) < page_size or not payload.get("properties", {}).get("exceededTransferLimit"):
            break
        offset += page_size
    return features


def geojson_to_boundary_df(features, code_field, name_field, out_code, out_name):
    """Turn GeoJSON features into a Spark DF with a GEOMETRY(4326) polygon column."""
    rows = []
    for feat in features:
        props = feat.get("properties", {})
        geom = feat.get("geometry")
        if geom is None:
            continue
        rows.append((props.get(code_field), props.get(name_field), json.dumps(geom)))
    df = spark.createDataFrame(rows, [out_code, out_name, "geojson"])
    # ST_GeomFromGeoJSON -> stamp SRID 4326. Keep only valid polygons (ST_IsValid);
    # ONS BFC boundaries are already clean, this just guards against stray artefacts.
    return (
        df.withColumn("geom", F.expr("ST_SetSRID(ST_GeomFromGeoJSON(geojson), 4326)"))
        .filter(F.expr("ST_IsValid(geom)"))
        .drop("geojson")
    )


regions = geojson_to_boundary_df(
    fetch_geojson_features(ONS_REGIONS_URL),
    "RGN23CD", "RGN23NM", "region_code", "region_name",
)
regions.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA}.bronze_regions"
)
print("bronze_regions rows:", spark.table(f"{CATALOG}.{SCHEMA}.bronze_regions").count())

lad = geojson_to_boundary_df(
    fetch_geojson_features(ONS_LAD_URL),
    "LAD23CD", "LAD23NM", "lad_code", "lad_name",
)
lad.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA}.bronze_local_authorities"
)
print("bronze_local_authorities rows:", spark.table(f"{CATALOG}.{SCHEMA}.bronze_local_authorities").count())

# COMMAND ----------

# MAGIC %md ## 3 · Wind resource raster + geobrix wheel
# MAGIC For the raster notebook we need (a) a real UK raster and (b) the geobrix wheel.
# MAGIC Both are staged into the Volume here so the raster notebook is fully offline afterwards.
# MAGIC
# MAGIC - **Global Wind Atlas** — mean wind speed at 100 m hub height for GB (GeoTIFF). This is
# MAGIC   exactly the resource surface you'd consult to decide where onshore wind should go.
# MAGIC - **geobrix wheel** — the Databricks Labs raster library (not on PyPI; pulled from the
# MAGIC   GitHub release so redeploys are reproducible).

# COMMAND ----------

GWA_WIND_URL = "https://globalwindatlas.info/api/gis/country/GBR/wind-speed/100"
GEOBRIX_VERSION = "0.4.3"
GEOBRIX_WHL_URL = (
    f"https://github.com/databrickslabs/geobrix/releases/download/"
    f"v{GEOBRIX_VERSION}/geobrix-{GEOBRIX_VERSION}-py3-none-any.whl"
)

# Wind raster (~60 MB BigTIFF). The Global Wind Atlas endpoint is dynamic and streams
# a much larger body to cloud egress with an unreliable Content-Length, which makes an
# in-notebook download fail intermittently (IncompleteRead). So the rule is:
#   1. If already staged in the Volume -> use it (the normal case; deploy.sh stages it).
#   2. Else try a best-effort download, but NEVER fail the build on it — the raster
#      notebook skips gracefully when the file is absent.
wind_local = f"{VOL_PATH}/gbr_wind_speed_100m.tif"
WIND_OK = os.path.exists(wind_local) and os.path.getsize(wind_local) >= 10_000_000
if WIND_OK:
    print(f"  wind raster present ({os.path.getsize(wind_local):,} bytes) — using staged copy")
else:
    try:
        download(GWA_WIND_URL, wind_local, min_bytes=10_000_000)
        WIND_OK = True
    except Exception as e:  # noqa: BLE001
        print(f"  WARNING: wind raster not available ({type(e).__name__}); raster step "
              f"will be skipped. Pre-stage it with: databricks fs cp <local.tif> {wind_local}")
        WIND_OK = False

# geobrix wheel (into a dedicated 'lib' subdir of the Volume)
os.makedirs(f"{VOL_PATH}/lib", exist_ok=True)
whl_local = f"{VOL_PATH}/lib/geobrix-{GEOBRIX_VERSION}-py3-none-any.whl"
download(GEOBRIX_WHL_URL, whl_local, min_bytes=100_000)

# COMMAND ----------

# MAGIC %md ## Landing summary

# COMMAND ----------

for t in ["bronze_repd_projects", "bronze_regions", "bronze_local_authorities"]:
    n = spark.table(f"{CATALOG}.{SCHEMA}.{t}").count()
    print(f"  {CATALOG}.{SCHEMA}.{t}: {n:,} rows")
print(f"\nVolume staged: {VOL_PATH} (REPD csv, wind GeoTIFF, geobrix wheel)")
print("Bronze layer ready. Next: 02_vector_spatial (native ST_ + H3) and 03_raster_geobrix.")
