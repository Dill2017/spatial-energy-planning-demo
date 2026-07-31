#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# create_genie_space.sh — create/refresh the "Spatial Energy Planning" Genie
# space over the demo's gold tables. Genie spaces aren't a native DAB resource
# yet, so deploy.sh calls this after the build job populates the tables.
#
# Usage: create_genie_space.sh <profile> <catalog> <schema> <warehouse_id>
# ---------------------------------------------------------------------------
set -euo pipefail
PROFILE="${1:?profile}"; CATALOG="${2:?catalog}"; SCHEMA="${3:?schema}"; WID="${4:?warehouse_id}"

read -r -d '' PAYLOAD <<JSON || true
{
  "display_name": "Spatial Energy Planning",
  "description": "Ask about renewable capacity, wind resource, and site suitability across GB — no SQL or GIS needed.",
  "warehouse_id": "${WID}",
  "table_identifiers": [
    "${CATALOG}.${SCHEMA}.gold_region_capacity",
    "${CATALOG}.${SCHEMA}.gold_h3_capacity",
    "${CATALOG}.${SCHEMA}.gold_site_suitability",
    "${CATALOG}.${SCHEMA}.silver_projects_located"
  ]
}
JSON

# The Genie "spaces" API requires a full serialized_space blob; the equivalent
# data-rooms endpoint accepts table_identifiers directly and is what the UI uses.
echo "Creating Genie space over ${CATALOG}.${SCHEMA}…"
RESP=$(databricks api post /api/2.0/data-rooms -p "$PROFILE" --json "$PAYLOAD" 2>&1) || {
  echo "  Genie/data-rooms API error (may be gated in some workspaces):"
  echo "$RESP" | sed 's/^/    /'
  echo "  Create it in the UI: Genie → New, add the gold_* / silver_projects_located tables."
  exit 0
}
echo "$RESP" | python3 -c "import sys,json; d=json.load(sys.stdin); print('  space_id:', d.get('space_id') or d.get('id') or '(created)')" 2>/dev/null || echo "$RESP"
