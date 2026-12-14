#!/usr/bin/env bash
# Runs the Spark streaming job and keeps it running:
#   - on macOS, `caffeinate -i` stops the Mac from idle-sleeping while the job runs (sleep breaks Spark);
#   - if the job still stops with an error, it is restarted after 10 seconds. This is safe because Spark
#     resumes from its checkpoint and every Elasticsearch write has a fixed _id (no duplicates).
# Stop it with Ctrl+C. Usage: scripts/run_spark.sh
set -uo pipefail                                     # Stop on unset variables or failed pipes (not on errors: we restart).
ROOT="$(cd "$(dirname "$0")/.." && pwd)"             # Project root folder.
cd "$ROOT/spark"                                     # sbt must run inside the spark/ project.

KEEP_AWAKE=()                                        # Command prefix that prevents sleep (empty by default).
if command -v caffeinate >/dev/null; then            # caffeinate exists (macOS)...
  KEEP_AWAKE=(caffeinate -i)                         # ...so keep the Mac awake while sbt runs.
fi

trap 'echo; echo "Stopped."; exit 0' INT TERM        # Ctrl+C: leave the loop instead of restarting.

while true; do                                       # Restart loop.
  "${KEEP_AWAKE[@]}" sbt -batch run                  # Run the job (blocks until it stops).
  status=$?                                          # Exit code of the job.
  echo "Spark job exited with code $status; restarting in 10 s (Ctrl+C to stop)..."  # Tell the user.
  sleep 10                                           # Short pause before restarting.
done
