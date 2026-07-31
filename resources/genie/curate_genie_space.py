#!/usr/bin/env python3
"""Create and curate the "Spatial Energy Planning" Genie space.

Follows the Genie enterprise curation hierarchy: UC metadata (done in notebook 05) →
example SQL (verified question→query pairs) → text instructions (behaviour/joins). This
script owns the space's instruction layer so the space is spatially-aware — it teaches
Genie to join and filter with ST_/H3 functions rather than inventing them.

Idempotent: finds the space by name (creates if absent), then replaces its instructions.

Usage: python3 curate_genie_space.py <profile> <catalog> <schema> <warehouse_id>
"""
import json
import subprocess
import sys

PROFILE, CATALOG, SCHEMA, WID = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
FQ = f"{CATALOG}.{SCHEMA}"


def api(method, path, payload=None):
    # CLI subcommands are lowercase (get/post/delete); --json carries the body.
    cmd = ["databricks", "api", method.lower(), path, "-p", PROFILE]
    if payload is not None:
        cmd += ["--json", json.dumps(payload)]
    out = subprocess.run(cmd, capture_output=True, text=True)
    try:
        return json.loads(out.stdout)
    except Exception:
        return {"_raw": out.stdout, "_err": out.stderr}


# ---------------------------------------------------------------------------
# 1. Find or create the space
# ---------------------------------------------------------------------------
TITLE = "Spatial Energy Planning"
existing = api("GET", "/api/2.0/data-rooms").get("data_rooms", [])
space = next((s for s in existing if (s.get("display_name") or "") == TITLE), None)

if space:
    space_id = space["space_id"]
    print(f"found existing space: {space_id}")
else:
    created = api("POST", "/api/2.0/data-rooms", {
        "display_name": TITLE,
        "description": "Ask about renewable capacity, wind resource, and site suitability "
                       "across Great Britain — spatially aware, no SQL or GIS needed.",
        "warehouse_id": WID,
        "table_identifiers": [
            f"{FQ}.gold_cell_planning",       # the spatially-aware planning view
            f"{FQ}.gold_region_capacity",
            f"{FQ}.gold_h3_capacity",
            f"{FQ}.gold_h3_wind",
            f"{FQ}.gold_site_suitability",
            f"{FQ}.silver_projects_located",
        ],
    })
    space_id = created.get("space_id") or created.get("id")
    if not space_id:
        print("could not create space:", created)
        sys.exit(0)
    print(f"created space: {space_id}")

base = f"/api/2.0/data-rooms/{space_id}"

# ---------------------------------------------------------------------------
# 2. Clear existing instructions (idempotent re-curation)
# ---------------------------------------------------------------------------
cur = api("GET", f"{base}/instructions").get("instructions", [])
for ins in cur:
    iid = ins.get("instruction_id") or ins.get("id")
    if iid:
        api("DELETE", f"{base}/instructions/{iid}")
print(f"cleared {len(cur)} existing instruction(s)")

# ---------------------------------------------------------------------------
# 3. Text instructions — behaviour + spatial join guidance
# ---------------------------------------------------------------------------
TEXT_INSTRUCTIONS = [
    ("Notes", f"""\
This space answers questions about Great Britain's renewable energy build-out and where new
onshore wind generation should go. It is spatially aware — location questions should be
answered with spatial SQL, not string matching on place names.

Spatial rules:
* `geom` columns are GEOMETRY in WGS84 (EPSG:4326). Treat `geom` as the source of truth for
  location; do not filter locations by matching text columns.
* For "in / within a region" questions, prefer the pre-joined view `{FQ}.gold_cell_planning`,
  which already carries `region_name` per H3 cell. Only compose a spatial join yourself if the
  view lacks a needed column.
* When you must join to a region boundary, use `ST_Contains(region.geom, ST_Centroid(cell.geom))`
  or `ST_Intersects(...)`. Join projects to regions with `ST_Contains(region.geom, project.geom)`.
* For distance / proximity / "within N km" questions, use the British National Grid geometry
  `geom_bng` (EPSG:27700, metres): `ST_DWithin(a.geom_bng, b.geom_bng, <metres>)` to pre-filter
  and `ST_Distance(a.geom_bng, b.geom_bng)` for exact metres. Convert a lon/lat point with
  `ST_Transform(ST_Point(lon, lat, 4326), 27700)`.
* The H3 cell (`h3_cell` / `h3_id`) is the shared key linking capacity, wind and suitability —
  join on it directly (no spatial op needed) when combining those per-cell tables.
* To plot results on a map, return the `geom` column (or `ST_X(geom)`/`ST_Y(geom)` for points).
* "Pipeline" capacity = not yet built (Awaiting/Under Construction, Application Submitted).
  "Operational" = live. Higher `suitability_score` = better site for new wind (0-100).

Out of scope (guides behaviour, not access): financial/LCOE analysis, real-time generation,
and offshore siting. Data covers GB; ONS `region_name` is England-only (NULL elsewhere)."""),
]

for title, content in TEXT_INSTRUCTIONS:
    api("POST", f"{base}/instructions",
        {"instruction_type": "TEXT_INSTRUCTION", "title": title, "content": content, "use_as_tool": False})
print(f"added {len(TEXT_INSTRUCTIONS)} text instruction(s)")

# ---------------------------------------------------------------------------
# 4. Example SQL — verified question→query pairs (the strongest accuracy lever
#    after UC metadata). Covers the guide's question shapes: aggregation, filter,
#    Top-N, multi-table join, and — crucially — spatial (proximity, point-in-region).
# ---------------------------------------------------------------------------
SQL_EXAMPLES = [
    ("Which region has the most wind capacity?",
     f"SELECT region_name, wind_mw\nFROM {FQ}.gold_region_capacity\nORDER BY wind_mw DESC\nLIMIT 1"),

    ("Show total renewable capacity by region, highest first.",
     f"SELECT region_name, total_capacity_mw, operational_mw\nFROM {FQ}.gold_region_capacity\n"
     f"ORDER BY total_capacity_mw DESC"),

    ("How much solar vs wind vs battery capacity is awaiting construction?",
     f"SELECT technology, ROUND(SUM(capacity_mw),0) AS capacity_mw, COUNT(*) AS projects\n"
     f"FROM {FQ}.silver_projects_located\nWHERE status = 'Awaiting Construction'\n"
     f"GROUP BY technology\nORDER BY capacity_mw DESC"),

    ("Where are the best sites for new wind generation?",
     f"-- Top suitability cells (0-100 score combines resource, grid proximity, headroom)\n"
     f"SELECT h3_id, region_name, ROUND(suitability_score,1) AS suitability_score,\n"
     f"       ROUND(wind_speed_100m,1) AS wind_speed_100m, ROUND(operational_mw,0) AS operational_mw\n"
     f"FROM {FQ}.gold_cell_planning\nORDER BY suitability_score DESC\nLIMIT 20"),

    ("What are the most suitable wind sites in the North East?",
     f"-- Region-specific: the view already carries region_name per H3 cell\n"
     f"SELECT h3_id, ROUND(suitability_score,1) AS suitability_score, ROUND(wind_speed_100m,1) AS wind_ms\n"
     f"FROM {FQ}.gold_cell_planning\nWHERE region_name = 'North East'\n"
     f"ORDER BY suitability_score DESC\nLIMIT 15"),

    ("How many renewable projects are within 15 km of Newcastle?",
     f"-- Proximity in metres via British National Grid (EPSG:27700)\n"
     f"SELECT COUNT(*) AS projects_within_15km\nFROM {FQ}.silver_projects_located\n"
     f"WHERE ST_DWithin(geom_bng, ST_Transform(ST_Point(-1.6178, 54.9783, 4326), 27700), 15000)"),

    ("List operational wind farms within 25 km of a point at lon -3.5, lat 55.0, nearest first.",
     f"-- Point-radius proximity; distance in metres from BNG geometry\n"
     f"WITH origin AS (SELECT ST_Transform(ST_Point(-3.5, 55.0, 4326), 27700) AS p)\n"
     f"SELECT s.site_name, s.technology, ROUND(s.capacity_mw,1) AS mw,\n"
     f"       ROUND(ST_Distance(s.geom_bng, o.p)/1000, 1) AS dist_km\n"
     f"FROM {FQ}.silver_projects_located s, origin o\n"
     f"WHERE s.technology LIKE 'Wind%' AND s.status = 'Operational'\n"
     f"  AND ST_DWithin(s.geom_bng, o.p, 25000)\nORDER BY dist_km\nLIMIT 20"),

    ("Which local authority has the most operational renewable capacity?",
     f"SELECT lad_name, ROUND(SUM(capacity_mw),0) AS operational_mw, COUNT(*) AS projects\n"
     f"FROM {FQ}.silver_projects_located\nWHERE status = 'Operational' AND lad_name IS NOT NULL\n"
     f"GROUP BY lad_name\nORDER BY operational_mw DESC\nLIMIT 10"),

    ("Show the H3 cells with the highest wind speed and how much capacity is already there.",
     f"-- H3 cell is the shared key across wind and capacity (no spatial op needed)\n"
     f"SELECT w.h3_id, ROUND(w.wind_speed_100m,1) AS wind_ms,\n"
     f"       ROUND(COALESCE(c.operational_mw,0),0) AS operational_mw,\n"
     f"       ROUND(COALESCE(c.pipeline_mw,0),0) AS pipeline_mw\n"
     f"FROM {FQ}.gold_h3_wind w\nLEFT JOIN {FQ}.gold_h3_capacity c USING (h3_cell)\n"
     f"ORDER BY w.wind_speed_100m DESC\nLIMIT 20"),

    ("Compare average suitability score across regions.",
     f"SELECT region_name, COUNT(*) AS cells, ROUND(AVG(suitability_score),1) AS avg_suitability,\n"
     f"       ROUND(AVG(wind_speed_100m),1) AS avg_wind_ms\n"
     f"FROM {FQ}.gold_cell_planning\nWHERE region_name IS NOT NULL\n"
     f"GROUP BY region_name\nORDER BY avg_suitability DESC"),

    ("Find high-wind areas with lots of headroom (little existing pipeline).",
     f"-- High resource + low saturation = strong new-build headroom\n"
     f"SELECT h3_id, region_name, ROUND(wind_speed_100m,1) AS wind_ms,\n"
     f"       ROUND(pipeline_mw,0) AS pipeline_mw, ROUND(suitability_score,1) AS suitability_score\n"
     f"FROM {FQ}.gold_cell_planning\nWHERE wind_speed_100m > 9 AND pipeline_mw < 10\n"
     f"ORDER BY wind_speed_100m DESC\nLIMIT 20"),

    ("What's the total pipeline capacity by technology across GB?",
     f"SELECT technology, ROUND(SUM(capacity_mw),0) AS pipeline_mw, COUNT(*) AS projects\n"
     f"FROM {FQ}.silver_projects_located\n"
     f"WHERE status IN ('Awaiting Construction','Under Construction','Application Submitted')\n"
     f"GROUP BY technology\nORDER BY pipeline_mw DESC"),
]

for title, sql in SQL_EXAMPLES:
    api("POST", f"{base}/instructions",
        {"instruction_type": "SQL_INSTRUCTION", "title": title, "content": sql, "use_as_tool": False})
print(f"added {len(SQL_EXAMPLES)} example-SQL instruction(s)")

print(f"\nGenie space curated: {space_id}")
print(f"  https://{PROFILE if '.' in PROFILE else '<workspace>'}/genie/rooms/{space_id}")
