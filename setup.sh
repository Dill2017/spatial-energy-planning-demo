#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# setup.sh — interactive configuration + preflight checks for the Spatial
# Energy Planning demo. Verifies every dependency a first-time deploy needs
# (CLI version, auth, Unity Catalog, privileges, serverless warehouse, Apps,
# outbound network), then writes .env (read by deploy.sh). Nothing is deployed
# here — this only checks and records your choices.
# ---------------------------------------------------------------------------
set -euo pipefail
cd "$(dirname "$0")"

# --- tiny output helpers ------------------------------------------------------
ok()   { printf "  \033[32m✓\033[0m %s\n" "$1"; }
warn() { printf "  \033[33m!\033[0m %s\n" "$1"; }
err()  { printf "  \033[31m✗\033[0m %s\n" "$1"; }
hr()   { printf "──────────────────────────────────────────────────────────────\n"; }

FAILED=0   # hard blockers (deploy will fail) — set to 1 to abort at the end
WARNED=0   # soft warnings (deploy may still work) — surfaced but not fatal

hr; echo " Spatial Energy Planning on Databricks — setup & preflight"; hr; echo

# ---- 0. Databricks CLI + version --------------------------------------------
# Apps in Asset Bundles require CLI >= 0.239.0. We check and compare.
if ! command -v databricks >/dev/null 2>&1; then
  err "Databricks CLI not found. Install: https://docs.databricks.com/dev-tools/cli/install.html"
  exit 1
fi
CLI_VER="$(databricks --version 2>/dev/null | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' | head -1)"
MIN_VER="0.239.0"
# version >= min ?  (sort -V puts the smaller first; if min sorts first, we're OK)
if [ "$(printf '%s\n%s\n' "$MIN_VER" "$CLI_VER" | sort -V | head -1)" = "$MIN_VER" ]; then
  ok "Databricks CLI v$CLI_VER (>= $MIN_VER, supports Apps in bundles)"
else
  err "Databricks CLI v$CLI_VER is too old — Apps in bundles need >= $MIN_VER. Upgrade the CLI."
  FAILED=1
fi

# ---- Python 3 (used by deploy.sh for the Genie curation step) ---------------
if command -v python3 >/dev/null 2>&1; then
  ok "python3 present ($(python3 --version 2>&1 | awk '{print $2}'))"
else
  warn "python3 not found — the Genie space curation step in deploy.sh will be skipped."
  WARNED=1
fi
echo

# ---- 1. Profile + auth ------------------------------------------------------
hr; echo " 1 · Workspace profile"; hr
echo "Configured CLI profiles:"
databricks auth profiles 2>/dev/null | sed 's/^/   /' || true
echo
read -rp "Databricks CLI profile to deploy with [DEFAULT]: " PROFILE
PROFILE="${PROFILE:-DEFAULT}"

if ! databricks current-user me -p "$PROFILE" >/dev/null 2>&1; then
  err "Profile '$PROFILE' isn't authenticated. Run:  databricks auth login --profile $PROFILE"
  exit 1
fi
WHO=$(databricks current-user me -p "$PROFILE" -o json | python3 -c "import sys,json;print(json.load(sys.stdin).get('userName',''))" 2>/dev/null || echo "")
ok "Authenticated as ${WHO:-unknown}"

# ---- Unity Catalog present on this workspace? -------------------------------
if databricks metastores current -p "$PROFILE" >/dev/null 2>&1; then
  ok "Unity Catalog metastore assigned to this workspace"
else
  err "No Unity Catalog metastore assigned. This demo requires UC (governed catalog/schema/volume, GEOMETRY types)."
  FAILED=1
fi
echo

# ---- 2. Catalog + privileges ------------------------------------------------
hr; echo " 2 · Unity Catalog"; hr
read -rp "Unity Catalog to use (must already exist) [main]: " CATALOG
CATALOG="${CATALOG:-main}"
if databricks catalogs get "$CATALOG" -p "$PROFILE" >/dev/null 2>&1; then
  ok "Catalog '$CATALOG' reachable"
else
  err "Catalog '$CATALOG' not found or no access."
  echo "        Create it once (Catalog Explorer → Create Catalog, or  CREATE CATALOG $CATALOG),"
  echo "        then re-run setup. On Default-Storage accounts a bare CREATE CATALOG may need an"
  echo "        explicit MANAGED LOCATION — see README → Troubleshooting."
  FAILED=1
fi

read -rp "Schema (database) to create for the demo [spatial_energy_planning]: " SCHEMA
SCHEMA="${SCHEMA:-spatial_energy_planning}"
read -rp "Volume name for raw data + raster + geobrix wheel [geo_raw]: " VOLUME
VOLUME="${VOLUME:-geo_raw}"

# Privilege probe: can we actually create a schema in this catalog? Try a scratch
# schema and drop it. This catches the "USE CATALOG but not CREATE SCHEMA" case early.
if [ "$FAILED" -eq 0 ]; then
  PROBE="_sep_preflight_$$"
  if databricks schemas create "$PROBE" "$CATALOG" -p "$PROFILE" >/dev/null 2>&1; then
    ok "You can CREATE SCHEMA in '$CATALOG' (verified with a scratch schema)"
    databricks schemas delete "${CATALOG}.${PROBE}" -p "$PROFILE" >/dev/null 2>&1 || \
      warn "couldn't drop probe schema ${CATALOG}.${PROBE} — remove it manually."
  else
    err "You lack CREATE SCHEMA on '$CATALOG'. Ask an admin for: GRANT CREATE SCHEMA ON CATALOG $CATALOG TO \`$WHO\`;"
    echo "        (You also need CREATE VOLUME + CREATE TABLE, and USE CATALOG/USE SCHEMA.)"
    FAILED=1
  fi
fi
echo

# ---- 3. Serverless SQL warehouse --------------------------------------------
hr; echo " 3 · SQL warehouse (dashboard / Genie / app)"; hr
echo "Serverless SQL warehouses in the workspace:"
WH_JSON="$(databricks warehouses list -p "$PROFILE" -o json 2>/dev/null || echo '[]')"
echo "$WH_JSON" | python3 -c "
import sys,json
whs=[w for w in json.load(sys.stdin) if w.get('enable_serverless_compute')]
if not whs:
    print('   (none found)')
for w in whs:
    print(f\"   {w['id']}  {w['name']}  ({w.get('state')})\")
" 2>/dev/null || echo "   (could not list)"
N_SERVERLESS="$(echo "$WH_JSON" | python3 -c "import sys,json;print(sum(1 for w in json.load(sys.stdin) if w.get('enable_serverless_compute')))" 2>/dev/null || echo 0)"
if [ "${N_SERVERLESS:-0}" -eq 0 ]; then
  warn "No serverless SQL warehouse found. The dashboard, Genie and app need one."
  echo "        Create one: SQL → SQL Warehouses → Create → type 'Serverless'. Then re-run setup."
  WARNED=1
fi
echo
read -rp "SQL warehouse id (serverless, for dashboard/Genie/app): " WAREHOUSE_ID
while [ -z "${WAREHOUSE_ID:-}" ]; do read -rp "  warehouse id is required: " WAREHOUSE_ID; done
# Verify the id exists + note serverless/DBSQL (GEOMETRY/ST_ need a recent DBSQL).
if databricks warehouses get "$WAREHOUSE_ID" -p "$PROFILE" >/dev/null 2>&1; then
  ok "Warehouse '$WAREHOUSE_ID' exists"
  IS_SL="$(databricks warehouses get "$WAREHOUSE_ID" -p "$PROFILE" -o json 2>/dev/null | python3 -c "import sys,json;print(json.load(sys.stdin).get('enable_serverless_compute'))" 2>/dev/null || echo)"
  [ "$IS_SL" = "True" ] && ok "Warehouse is serverless" || warn "Warehouse may not be serverless — serverless is recommended (native ST_/GEOMETRY, no cluster to babysit)."
else
  err "Warehouse id '$WAREHOUSE_ID' not found in this workspace."
  FAILED=1
fi
echo

# ---- 4. Databricks Apps enabled? --------------------------------------------
hr; echo " 4 · Databricks Apps"; hr
if databricks apps list -p "$PROFILE" >/dev/null 2>&1; then
  ok "Apps API reachable (the site-suitability app can deploy)"
else
  warn "Apps API not reachable / not enabled. The dashboard + Genie + pipeline still work;"
  echo "        the app won't. Enable Databricks Apps for the workspace, or skip the app step."
  WARNED=1
fi
echo

# ---- 5. Outbound network (public data + geobrix wheel) ----------------------
hr; echo " 5 · Outbound network (the pipeline downloads public data at run time)"; hr
# These downloads happen from the *serverless compute*, not this machine — but a quick
# local reachability probe catches obviously-blocked endpoints and stale URLs early.
check_url() { # name url
  if curl -fsI --max-time 20 "$2" >/dev/null 2>&1; then ok "$1 reachable"; else
    warn "$1 not reachable from here ($2)"; echo "        If serverless egress is also restricted, see README → Troubleshooting (offline staging)."; WARNED=1; fi
}
check_url "REPD (gov.uk)"        "https://assets.publishing.service.gov.uk/"
check_url "ONS boundaries"       "https://services1.arcgis.com/"
check_url "geobrix wheel (GitHub release)" "https://github.com/databrickslabs/geobrix/releases"
check_url "Global Wind Atlas"    "https://globalwindatlas.info/"
echo

# ---- 6. Write .env -----------------------------------------------------------
cat > .env <<EOF
# Generated by setup.sh — used by deploy.sh
DATABRICKS_PROFILE=$PROFILE
DEMO_CATALOG=$CATALOG
DEMO_SCHEMA=$SCHEMA
DEMO_VOLUME=$VOLUME
DEMO_WAREHOUSE_ID=$WAREHOUSE_ID
EOF

hr
if [ "$FAILED" -ne 0 ]; then
  err "Preflight found blocking issues (above). Fix them, then re-run ./setup.sh."
  echo "    (.env was still written so you can inspect / edit it.)"
  exit 1
fi
ok "Preflight passed$([ "$WARNED" -ne 0 ] && echo " (with warnings — review above)")."
echo
echo "Wrote .env:"; sed 's/^/   /' .env
echo; echo "Next:  ./deploy.sh"
