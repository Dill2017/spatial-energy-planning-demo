"""Site-Suitability Explorer — Databricks App.

An interactive planning tool over the `gold_site_suitability` table:
  • re-weight the suitability score live (resource vs. grid vs. headroom),
  • see the H3 hex mesh re-rank on a deck.gl map,
  • save a shortlist of chosen cells back to the governed `candidate_sites` table.

Backend data via the SQL warehouse (Delta), auth via the app service principal
(SDK Config auto-detects the injected client id/secret). No hardcoded tokens.
"""
import os
import datetime as dt

from fastapi import FastAPI, Body
from fastapi.responses import HTMLResponse, JSONResponse
from databricks import sql
from databricks.sdk.core import Config

# These are injected by the bundle app resource (resources/app.yml → config.env), which is
# driven by the deploy-time --var values. Fail loudly if they're missing rather than silently
# defaulting to some other workspace's catalog and querying tables that don't exist.
CATALOG = os.getenv("DEMO_CATALOG")
SCHEMA = os.getenv("DEMO_SCHEMA")
WAREHOUSE_ID = os.getenv("DATABRICKS_WAREHOUSE_ID")

_missing = [n for n, v in
            {"DEMO_CATALOG": CATALOG, "DEMO_SCHEMA": SCHEMA,
             "DATABRICKS_WAREHOUSE_ID": WAREHOUSE_ID}.items() if not v]
if _missing:
    raise RuntimeError(
        "Missing required environment variable(s): " + ", ".join(_missing) + ". "
        "These are set by resources/app.yml (config.env) at deploy time — redeploy the bundle "
        "with ./deploy.sh. Do not set them in src/app/app.yaml (they won't pick up your --var)."
    )

app = FastAPI(title="Site-Suitability Explorer")
cfg = Config()  # picks up app SP creds + host from the Apps runtime


def _http_path() -> str:
    return f"/sql/1.0/warehouses/{WAREHOUSE_ID}"


def query(statement: str, params: list | None = None):
    with sql.connect(
        server_hostname=cfg.host.replace("https://", ""),
        http_path=_http_path(),
        credentials_provider=lambda: cfg.authenticate,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(statement, params or [])
            cols = [c[0] for c in cur.description] if cur.description else []
            rows = cur.fetchall()
    return [dict(zip(cols, r)) for r in rows]


@app.get("/api/suitability")
def suitability(w_resource: float = 0.5, w_grid: float = 0.3, w_headroom: float = 0.2,
                min_score: float = 0.0, limit: int = 4000):
    """Return H3 cells as GeoJSON, re-scored live with the caller's weights.

    We recompute the weighted total from the stored component sub-scores, so moving
    a slider is instant and doesn't re-run the pipeline. Geometry is emitted as
    GeoJSON via ST_AsGeoJSON for deck.gl.
    """
    total = (w_resource + w_grid + w_headroom) or 1.0
    wr, wg, wh = w_resource / total, w_grid / total, w_headroom / total
    # Re-weight from the stored component sub-scores. Filter on the computed score via a
    # subquery (QUALIFY needs a window function, so a plain WHERE on the alias won't work).
    stmt = f"""
      SELECT * FROM (
        SELECT h3_id,
               ST_AsGeoJSON(geom)      AS geojson,
               wind_speed_100m,
               operational_mw,
               pipeline_mw,
               score_resource, score_grid, score_headroom,
               ROUND(? * score_resource + ? * score_grid + ? * score_headroom, 1) AS score
        FROM {CATALOG}.{SCHEMA}.gold_site_suitability
      )
      WHERE score >= ?
      ORDER BY score DESC
      LIMIT ?
    """
    rows = query(stmt, [wr, wg, wh, min_score, limit])
    return JSONResponse({"count": len(rows), "cells": rows,
                         "weights": {"resource": wr, "grid": wg, "headroom": wh}})


@app.post("/api/shortlist")
def shortlist(payload: dict = Body(...)):
    """Append chosen cells to the governed candidate_sites table (writeback)."""
    ids = payload.get("h3_ids", [])
    note = (payload.get("note") or "shortlisted via app")[:200]
    if not ids:
        return JSONResponse({"saved": 0})
    who = "app"
    now = dt.datetime.utcnow().isoformat()
    # Insert selected cells by joining back to the scored table for their attributes.
    placeholders = ",".join(["?"] * len(ids))
    stmt = f"""
      INSERT INTO {CATALOG}.{SCHEMA}.candidate_sites
      SELECT h3_id, suitability_score, wind_speed_100m, ?, ?, TIMESTAMP(?), geom
      FROM {CATALOG}.{SCHEMA}.gold_site_suitability
      WHERE h3_id IN ({placeholders})
    """
    query(stmt, [note, who, now, *ids])
    return JSONResponse({"saved": len(ids)})


@app.get("/api/saved")
def saved():
    rows = query(f"""
      SELECT h3_id, ROUND(suitability_score,1) AS suitability_score, note,
             date_format(saved_at,'yyyy-MM-dd HH:mm') AS saved_at
      FROM {CATALOG}.{SCHEMA}.candidate_sites ORDER BY saved_at DESC LIMIT 200
    """)
    return JSONResponse({"count": len(rows), "rows": rows})


@app.get("/", response_class=HTMLResponse)
def index():
    return HTMLResponse(INDEX_HTML)


# The single-page UI (deck.gl map + weight sliders + shortlist), served inline
# so the app is one self-contained file. Kept in a separate module string for clarity.
from ui import INDEX_HTML  # noqa: E402
