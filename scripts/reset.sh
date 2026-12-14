#!/usr/bin/env bash
# Wipes ALL pipeline data and starts clean: Kafka log + Spark checkpoints + Elasticsearch indices.
# They must be reset together, or Spark's saved offsets no longer match Kafka.
# Stop the Spark job and the replay first. Kibana objects are kept.
set -euo pipefail                                    # Stop on any error, unset variable or failed pipe.
ROOT="$(cd "$(dirname "$0")/.." && pwd)"             # Project root folder.
ES_URL="${ES_URL:-http://localhost:9200}"            # Elasticsearch address.
INDICES="sales-transactions,cms-top-products,sales-by-branch-window,cms-evaluation"  # Indices to delete.

if [[ "${1:-}" != "--yes" ]]; then                   # Without --yes, ask before deleting anything.
  read -r -p "Delete all Kafka data, Spark checkpoints and indices ($INDICES)? [y/N] " answer  # Ask.
  [[ "$answer" == "y" || "$answer" == "Y" ]] || { echo "Aborted."; exit 1; }  # Anything but y stops here.
fi

if pgrep -f '[s]bt-launch|producer/[r]eplay_dataset.py' >/dev/null; then  # Spark or replay still running?
  echo "Spark job or replay is still running; stop them first." >&2  # ([s] trick: pgrep does not match itself.)
  exit 1                                             # Refuse to continue.
fi

cd "$ROOT/docker"                                    # docker compose commands run from here.
docker compose stop kafka                            # Stop Kafka so its files can be deleted safely.
rm -rf "$ROOT/runtime/kafka-data" "$ROOT/runtime/checkpoints"  # Delete Kafka's log and Spark's checkpoints.
mkdir -p "$ROOT/runtime/kafka-data" "$ROOT/runtime/checkpoints"  # Recreate the empty folders.
docker compose up -d kafka                           # Start Kafka again (empty).

echo "Waiting for Kafka..."                          # Kafka needs a few seconds to start.
until docker exec supermarket-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --list >/dev/null 2>&1; do sleep 2; done  # Retry until it answers.
docker exec supermarket-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic sales-events --partitions 3 --replication-factor 1  # Create the topic: 3 partitions, 1 copy.

curl -s -X DELETE "$ES_URL/$INDICES?ignore_unavailable=true" && echo  # Delete the indices (ignore missing ones).
"$ROOT/elasticsearch/setup_indices.sh"               # Recreate them with the explicit mappings.
echo "Reset complete."                               # Done.
