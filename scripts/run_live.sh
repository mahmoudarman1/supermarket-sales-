#!/usr/bin/env bash
# One command for a live demo: start everything from empty and stream the dataset in,
# so the Kibana dashboard visibly grows while you watch (it refreshes every 5 seconds).
#
# Steps: start Docker -> stop an old Spark job -> clear old data -> import dashboard
#        -> start Spark in the background -> open the dashboard -> replay the dataset.
#
# Usage:  scripts/run_live.sh            (2,000 events/s, about 9 minutes)
#         scripts/run_live.sh 500        (slower, about 35 minutes)
# Ctrl+C stops the replay; Spark keeps running. Stop everything with scripts/stop.sh.
set -euo pipefail                                    # Stop on any error, unset variable or failed pipe.
ROOT="$(cd "$(dirname "$0")/.." && pwd)"             # Project root folder.
RATE="${1:-2000}"                                    # Events per second (first argument, default 2000).
DASHBOARD="http://localhost:5601/app/dashboards#/view/online-retail-dashboard"  # Dashboard address.
SPARK_LOG="$ROOT/runtime/spark.log"                  # Where Spark's console output goes.
cd "$ROOT"                                           # Run everything from the project root.

if [[ ! -f data/online_retail_ii.csv ]]; then        # Dataset file missing...
  echo "Missing data/online_retail_ii.csv: put the dataset file there first." >&2  # ...say what to do...
  exit 1                                             # ...and stop before any old data is cleared.
fi

echo "1/6 Starting Kafka, Elasticsearch and Kibana..."
(cd docker && docker compose up -d >/dev/null)       # Start (or keep) the three containers.
until curl -s localhost:5601/api/status | grep -q '"level":"available"'; do sleep 3; done  # Wait for Kibana.

echo "2/6 Stopping any old Spark job..."
pkill -f '[r]un_spark.sh' || true                    # Stop the restart loop ([r] = don't match this line).
pkill -f '[s]bt-launch' || true                      # Stop sbt and the Spark job inside it.
while pgrep -f '[s]bt-launch' >/dev/null; do sleep 1; done  # Wait until it has really stopped.

echo "3/6 Clearing old data (Kafka, checkpoints, indices)..."
scripts/reset.sh --yes >/dev/null                    # Empty topic + empty indices with mappings.

echo "4/6 Importing the dashboard..."
kibana/import_dashboard.sh >/dev/null                # Make sure the dashboard is current.

echo "5/6 Starting Spark (log: runtime/spark.log)..."
nohup scripts/run_spark.sh >"$SPARK_LOG" 2>&1 &      # Spark in the background, keeps running after this script.
until curl -s localhost:4040/api/v1/applications >/dev/null 2>&1; do sleep 2; done  # Wait for Spark's UI = ready.

echo "6/6 Opening the dashboard and streaming the data at $RATE events/s..."
open "$DASHBOARD" 2>/dev/null || echo "Open $DASHBOARD"  # Open it in the browser (macOS), or print the link.
.venv/bin/python producer/replay_dataset.py --rate "$RATE"  # Stream the dataset; prints progress.

echo "Replay finished. Spark is still running; stop everything with scripts/stop.sh"  # Final hint.
