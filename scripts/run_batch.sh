#!/usr/bin/env bash
# Runs the Spark SQL batch job over the stored dataset (data/online_retail_ii.csv).
# Results are printed and saved as CSV files under runtime/batch-results/<query>/.
# Needs no Docker, Kafka or Elasticsearch: only Java and sbt.
set -euo pipefail                                    # Stop on errors, unset variables or failed pipes.
ROOT="$(cd "$(dirname "$0")/.." && pwd)"             # Project root folder.

if [[ ! -f "$ROOT/data/online_retail_ii.csv" ]]; then  # The dataset must be there.
  echo "Missing data/online_retail_ii.csv (run: .venv/bin/python scripts/download_dataset.py)" >&2
  exit 1                                             # Stop with an error.
fi

cd "$ROOT/spark"                                     # sbt must run inside the spark/ project.
echo "Compiling (sbt)..."                            # Progress message.
# Let sbt compile and print the classpath only, then run the job in a plain JVM.
# (Running it inside sbt works too, but Hadoop then prints a harmless error after sbt
# removes its temporary jars.) --no-server keeps it independent of a running streaming job.
CLASSPATH_LINE="$(sbt -batch -error --no-server "export Compile/fullClasspath" | tail -1)"
echo "Running the Spark SQL batch job..."            # Progress message.
java -cp "$CLASSPATH_LINE" com.supermarket.SalesBatchAnalytics  # Run it; results go to runtime/batch-results/.
