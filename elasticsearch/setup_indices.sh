#!/usr/bin/env bash
# Creates the Elasticsearch indices with explicit mappings (one JSON file per index in mappings/).
# If an index already exists, its mapping is updated instead (new fields are added).
set -euo pipefail                                    # Stop on any error, unset variable or failed pipe.
ES_URL="${ES_URL:-http://localhost:9200}"            # Elasticsearch address (override with ES_URL=...).
DIR="$(cd "$(dirname "$0")" && pwd)/mappings"        # Absolute path of the mappings folder.

for file in "$DIR"/*.json; do                        # For every mapping file...
  index="$(basename "$file" .json)"                  # ...the index name is the file name without .json.
  if curl -sf -o /dev/null -I "$ES_URL/$index"; then # HEAD request succeeds = the index already exists.
    echo "Updating mapping: $index"                  # Say what we do.
    python3 -c 'import json,sys; print(json.dumps(json.load(open(sys.argv[1]))["mappings"]))' "$file" |
      curl -sf -X PUT "$ES_URL/$index/_mapping" -H 'Content-Type: application/json' --data-binary @- && echo
                                                     # Send only the "mappings" part to the _mapping API.
  else                                               # The index does not exist yet.
    echo "Creating index: $index"                    # Say what we do.
    curl -sf -X PUT "$ES_URL/$index" -H 'Content-Type: application/json' --data-binary "@$file" && echo
                                                     # Create it with settings + mappings from the file.
  fi
done
