#!/usr/bin/env bash
# Stops the whole project: replay, Spark and the Docker containers. All data is kept.
# Start again with scripts/run_live.sh (fresh live demo) or `cd docker && docker compose up -d` (just view).
set -uo pipefail                                     # Unset variables are errors; keep going if nothing to stop.
ROOT="$(cd "$(dirname "$0")/.." && pwd)"             # Project root folder.

pkill -f 'producer/[r]eplay_dataset.py' && echo "Stopped the replay."  # Stop the producer if running.
pkill -f '[r]un_spark.sh' && echo "Stopped the Spark restart loop."    # Stop the loop first so it can't restart Spark.
pkill -f '[s]bt-launch' && echo "Stopped Spark."                       # Stop sbt and the Spark job.
(cd "$ROOT/docker" && docker compose stop)           # Stop Kafka, Elasticsearch and Kibana (containers kept).
echo "Everything stopped. Your data is kept."        # Done.
