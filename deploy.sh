#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# deploy.sh — validate, deploy, build data, and start the app.
# Reads .env written by setup.sh. Re-runnable (idempotent).
# ---------------------------------------------------------------------------
set -euo pipefail
cd "$(dirname "$0")"

[ -f .env ] || { echo "❌ No .env — run ./setup.sh first."; exit 1; }
set -a; source .env; set +a

PROFILE="${DATABRICKS_PROFILE:?}"
VARS=(--var "catalog=${DEMO_CATALOG}" --var "schema=${DEMO_SCHEMA}" \
      --var "raster_volume=${DEMO_VOLUME}" --var "warehouse_id=${DEMO_WAREHOUSE_ID}")

echo "▶ Target profile : $PROFILE"
echo "▶ Catalog.schema : ${DEMO_CATALOG}.${DEMO_SCHEMA}"
echo "▶ Warehouse      : ${DEMO_WAREHOUSE_ID}"
echo

echo "── 1/4 · validate ─────────────────────────────────────────────"
databricks bundle validate -p "$PROFILE" "${VARS[@]}"

echo "── 2/4 · deploy ───────────────────────────────────────────────"
databricks bundle deploy -p "$PROFILE" "${VARS[@]}"

echo "── 3/4 · build data (run pipeline, waits for completion) ──────"
echo "   (downloads public data, builds vector + raster + suitability tables)"
databricks bundle run neso_geo_build -p "$PROFILE" "${VARS[@]}"

echo "── 4/5 · create + curate the Genie space ──────────────────────"
python3 resources/genie/curate_genie_space.py "$PROFILE" "$DEMO_CATALOG" "$DEMO_SCHEMA" "$DEMO_WAREHOUSE_ID" || true

echo "── 5/5 · start the app ────────────────────────────────────────"
databricks bundle run site_suitability_app -p "$PROFILE" "${VARS[@]}" || {
  echo "   (app start returned non-zero — check: databricks apps logs <app-name> -p $PROFILE)"; }

echo
echo "✅ Done. Open the workspace to explore:"
echo "   • Dashboard : Dashboards → 'Spatial Energy Planning'"
echo "   • Genie     : Genie → 'Spatial Energy Planning'"
echo "   • App       : Compute → Apps → 'site-suitability…'"
echo "   • Notebooks : Workspace → .bundle/spatial-energy-planning-demo"
