#!/usr/bin/env bash
# Builds the dashboard saved objects and imports them into Kibana (overwrites existing ones).
set -euo pipefail                                    # Stop on any error, unset variable or failed pipe.
KIBANA_URL="${KIBANA_URL:-http://localhost:5601}"    # Kibana address (override with KIBANA_URL=...).
DIR="$(cd "$(dirname "$0")" && pwd)"                 # Absolute path of this script's folder (kibana/).

python3 "$DIR/build_dashboard.py"                    # Regenerate online-retail-dashboard.ndjson.
curl -sf -X POST "$KIBANA_URL/api/saved_objects/_import?overwrite=true" \
  -H 'kbn-xsrf: true' \
  --form "file=@$DIR/online-retail-dashboard.ndjson" # Upload the file; overwrite=true replaces older versions;
                                                     # kbn-xsrf is a header Kibana requires for API writes.
echo                                                 # New line after Kibana's JSON answer.
echo "Dashboard: $KIBANA_URL/app/dashboards#/view/online-retail-dashboard"  # Where to open it.
