# Online Retail Sales Streaming

Real-time pipeline that replays a real retail dataset (UCI Online Retail II) through Kafka,
processes it with Spark Structured Streaming, estimates top-selling products with a
Count-Min Sketch, stores the results in Elasticsearch and shows them in Kibana.

```
data/online_retail_ii.csv ──► producer/replay_dataset.py ──► Kafka "sales-events"
   ──► Spark Structured Streaming (Scala) ──► Elasticsearch ──► Kibana dashboard
```

## Dataset

**UCI Online Retail II**: 1,044,848 invoice lines from a UK online gift retailer,
Dec 2009 – Dec 2011, about 4,600 products and 43 countries, prices in GBP.
Licence CC BY 4.0. Chen, D. (2012), UCI Machine Learning Repository,
https://archive.ics.uci.edu/dataset/502/online+retail+ii

Field mapping used by the producer:

| Event field | Dataset column | Note |
|---|---|---|
| `transaction_id` | Invoice + line number | Deterministic, so a re-run overwrites |
| `branch_id` | Country | Countries play the role of branches |
| `terminal_id` | — | Always `ONLINE` |
| `cashier_id` | Customer ID | `GUEST` when missing |
| `product_id` / `product_name` | StockCode / Description | |
| `quantity`, `unit_price`, `total` | Quantity, Price, Quantity × Price | |
| `timestamp` | InvoiceDate | Original event time |

Rows are replayed raw. Spark cleans them by dropping returns (negative quantity), zero prices and
service codes (postage, fees, manual adjustments, vouchers).

## Layout

| Path | Contents |
|---|---|
| `docker/docker-compose.yml` | Kafka, Elasticsearch, Kibana |
| `data/online_retail_ii.csv` | The dataset (92 MB), sorted by invoice date |
| `producer/replay_dataset.py` | Replays the dataset into Kafka at a controlled rate |
| `spark/` | sbt project: streaming job, Spark SQL batch job, schema, Elasticsearch writer |
| `elasticsearch/` | Explicit index mappings + `setup_indices.sh` |
| `kibana/` | Dashboard definition (`build_dashboard.py`) + `import_dashboard.sh` |
| `scripts/run_live.sh`, `scripts/stop.sh` | Start a fresh live run / stop everything |
| `scripts/run_spark.sh` | Runs the Spark job, keeps the Mac awake, restarts it if it stops |
| `scripts/run_batch.sh` | Runs the Spark SQL batch job; results in `runtime/batch-results/` |
| `scripts/download_dataset.py` | Downloads the dataset from UCI and rebuilds `data/online_retail_ii.csv` |
| `scripts/reset.sh` | Wipes Kafka data, Spark checkpoints and indices together |
| `runtime/` | Local state: Kafka log, Spark checkpoints (git-ignored) |

## How to run the project, step by step

Run every command from the project's main folder (the one that contains this README).

### Step 1. Install the tools (once)

| Tool | Version | Check it with |
|---|---|---|
| Docker Desktop | any recent version | `docker --version` |
| Java | 17 or 21 | `java -version` |
| sbt | any recent version | `sbt --script-version` |
| Python | 3.12 | `python3.12 --version` |

On a Mac with [Homebrew](https://brew.sh):

```bash
brew install --cask docker
brew install openjdk@21 sbt python@3.12
```

### Step 2. Check that the dataset is there

```bash
ls -lh data/online_retail_ii.csv
```

You should see one file of about 90 MB. The pipeline reads this file directly.

If the file is missing, download it after Step 3 (about 46 MB from UCI, under a minute):

```bash
.venv/bin/python scripts/download_dataset.py
```

The script joins the two Excel sheets into the same CSV, byte for byte. It never replaces an
existing file unless you add `--force`.

### Step 3. Create the Python environment (once)

```bash
python3.12 -m venv .venv
.venv/bin/pip install -r producer/requirements.txt
```

### Step 4. Start Docker

Open the **Docker Desktop** app and wait until it says it is running.

### Step 5. Run the project

```bash
scripts/run_live.sh
```

> This clears the results of the previous run, so that you can watch the dashboard fill from zero.

The script prints its progress:

```
1/6 Starting Kafka, Elasticsearch and Kibana...
2/6 Stopping any old Spark job...
3/6 Clearing old data (Kafka, checkpoints, indices)...
4/6 Importing the dashboard...
5/6 Starting Spark (log: runtime/spark.log)...
6/6 Opening the dashboard and streaming the data at 2000 events/s...
```

The first run takes longer, because Docker and sbt download their images and libraries.

### Step 6. Watch the dashboard

The dashboard opens in your browser. If it does not, open
http://localhost:5601/app/dashboards#/view/online-retail-dashboard

It refreshes every 5 seconds: the totals climb and the charts fill in from December 2009 to December 2011.
The whole dataset takes about 9 minutes. To go slower, pass the number of events per second:

```bash
scripts/run_live.sh 500      # about 35 minutes
```

### Step 7. Check the result

When the terminal says `Replay finished`, give Spark a minute to finish, then run:

```bash
curl "localhost:9200/sales-transactions/_count"
curl "localhost:9200/sales-by-branch-window/_count"
```

The counts should be **1015071** and **2827**.

### Step 8. Stop the project

```bash
scripts/stop.sh
```

This stops the replay, Spark and Docker's containers. Your results are kept. Until you run it,
Spark keeps running and keeps the Mac awake.

### Run the Spark SQL batch job (optional)

```bash
scripts/run_batch.sh
```

It needs only Java and sbt, not Docker. It reads `data/online_retail_ii.csv`, prints six result
tables and saves each as a CSV file under `runtime/batch-results/<query>/`. It takes about 20 seconds,
and it can run while the streaming job is running.

### See the last results again without a new run

```bash
cd docker && docker compose up -d && cd ..
```

Wait about a minute, then open the dashboard link from step 6. Spark is not needed for this.

### Run each part by hand (optional)

`run_live.sh` does all of this for you. Use these commands to show each part separately.

```bash
# Terminal 1: services, empty indices, dashboard, then Spark (leave it running)
scripts/stop.sh
cd docker && docker compose up -d && cd ..
scripts/reset.sh             # answer y
kibana/import_dashboard.sh   # if it fails, Kibana is still starting: wait a minute and repeat
scripts/run_spark.sh

# Terminal 2: send the CSV to Kafka
.venv/bin/python producer/replay_dataset.py --rate 2000
```

### If something goes wrong

| Problem | What to do |
|---|---|
| `Cannot connect to the Docker daemon` | Docker Desktop is not running. Open it and try again |
| `Missing data/online_retail_ii.csv` | Run `.venv/bin/python scripts/download_dataset.py` |
| It stays on `5/6 Starting Spark` | Read the log: `tail -50 runtime/spark.log`. Check that `java -version` shows 17 or 21 |
| The dashboard does not change | All the data is already loaded. Start a new run with `scripts/run_live.sh` |
| A chart says "Missing field" | Reload the page with Cmd+Shift+R |
| `port is already allocated` | Another program uses port 9092, 9200 or 5601. Stop it and try again |
| Spark stopped after the Mac slept | `run_spark.sh` restarts it, and it continues from its checkpoint |

## Dashboard panels

- Headline numbers: total revenue, invoice lines, units sold, average line value
- Top 10 products by revenue and by units sold
- Lowest 5 countries by revenue and by units sold
- Sales by product: units, revenue and invoice lines (top 500 products by revenue)
- Revenue over time
- Count-Min Sketch estimated units for the top products (approximate)
- Revenue per country in daily windows (the stateful streaming query)
- Count-Min Sketch vs exact: relative error, max error, top-10 overlap, error-bound check,
  running time and memory per micro-batch

To change a chart, edit `kibana/build_dashboard.py` and re-run `kibana/import_dashboard.sh`.

## Spark SQL batch job

`SalesBatchAnalytics.scala` reads the stored dataset once with an explicit schema and registers three
SQL views: `raw_lines` (the CSV), `sales` (clean product sales, same rules as the streaming job) and
`returns` (negative quantities). Every result is then a plain `spark.sql(...)` query:

| Query | What it answers | SQL features |
| --- | --- | --- |
| `totals` | Lines, invoices, products, customers, countries, revenue, units. Matches the streaming job: 1,015,071 lines, £19,700,954.44 | `COUNT(DISTINCT)`, `SUM` |
| `top_products_by_revenue` | Top 10 products by revenue | `GROUP BY`, `ORDER BY`, `LIMIT` |
| `top_products_by_units` | Top 10 products by units | same |
| `weakest_countries` | 5 weakest countries by revenue and by units | CTE, `RANK() OVER` |
| `monthly_revenue` | Revenue, UK share and customers per month, change from the month before | `DATE_FORMAT`, `LAG() OVER` |
| `top_products_net_of_returns` | Top 10 by revenue after taking off units the same customers returned | joins, `LEAST`, `LEFT JOIN`, `RANK() OVER` |

The last query fixes a weakness of the streaming numbers. Cleaning drops return lines but keeps the orders
they cancel, so two cancelled bulk orders (PAPER CRAFT, LITTLE BIRDIE: 80,995 units; MEDIUM CERAMIC TOP
STORAGE JAR) rank in the gross top 10. Matched to their returns, both drop out. A return is matched by
customer and product, at most the units that customer bought, at the customer's average price; returns by
guests (no customer ID) cannot be matched.

## Spark streaming queries

Both queries read the `sales-events` topic and run in the same application.

1. **`transactions-and-cms`** (stateless, `foreachBatch`): cleans rows, indexes them,
   builds a Count-Min Sketch per micro-batch (one sketch per partition, merged with `treeReduce`),
   writes the approximate top 10 products, then evaluates the sketch against exact counts.
2. **`branch-windows`** (stateful): `withWatermark("event_time", "1 hour")` +
   `groupBy(window(event_time, "1 day"), branch_id)` → revenue, units, invoice lines per country per day.
   Output mode `update` re-emits only the windows that changed, and the `_id`
   `duration|country|windowStart` turns each write into an upsert. Events more than 1 hour behind the latest
   event time are dropped, and Spark then frees that window's state.
   Override with the `WINDOW_DURATION` / `WATERMARK_DELAY` environment variables.

## Count-Min Sketch parameters

`eps = 0.01`, `confidence = 0.99`, `seed = 42` (in `SupermarketStreaming.scala`).
Spark sizes the sketch as `width = ceil(2/eps) = 200` and `depth = ceil(-log2(1-confidence)) = 7`,
which is 1,400 64-bit counters (~11 KB), whatever the number of products. The guarantee: an estimate never
undercounts, and the chance that it exceeds the true count by more than `eps * N` is at most 1%
(N = total units in the batch).

Each micro-batch writes one `cms-evaluation` document comparing the sketch with an exact `groupBy`:
mean/max absolute error, mean relative error, share of estimates within `eps * N`,
top-10 overlap, running time and memory (`SizeEstimator`: sketch vs exact map).

Results of a full replay (479 micro-batches, ~1,000 distinct products per batch):

| | Sketch | Exact |
|---|---|---|
| Memory per batch | 11.2 KB (constant) | 62 KB on average |
| Time per batch | 12.7 ms | 21.8 ms |
| Estimates within `eps * N` | 100% | — |
| Top-10 overlap with exact | 90.6% | — |
| Mean relative error | 585% | — |

The relative error is high because CMS error is additive: an overestimate of ~20 units is tiny
for a best-seller but huge for a product sold once. This is why a CMS suits heavy hitters
(top products) rather than counting rare products.

## Elasticsearch indices

| Index | Content | `_id` |
|---|---|---|
| `sales-transactions` | Every clean invoice line | `transaction_id` |
| `cms-top-products` | Sketch top 10 per micro-batch | `batch-product` |
| `sales-by-branch-window` | Revenue/units/lines per country per window | `duration\|country\|windowStartEpoch` |
| `cms-evaluation` | Sketch vs exact per micro-batch | `batch_id` |

All four use explicit `dynamic: strict` mappings (in `elasticsearch/mappings/`, each field has a
`meta.description`), 1 shard and 0 replicas (single node, small volume), and deterministic `_id`s,
so a replayed batch or an updated window overwrites its document instead of duplicating it.

## Configuration

- Spark checkpoint root: `CHECKPOINT_DIR` (default `../runtime/checkpoints`, relative to `spark/`).
- Window length / watermark: `WINDOW_DURATION` (default `1 day`) / `WATERMARK_DELAY` (default `1 hour`).
- Kafka `localhost:9092`, topic `sales-events`, Elasticsearch `localhost:9200`: hard-coded in the
  Scala sources; the producer accepts `--bootstrap` and `--topic`.

## Reset state

Stop the Spark job and the replay, then run `scripts/reset.sh`. It clears the Kafka data,
the Spark checkpoints and the four indices together (clearing only one leaves Spark's offsets
out of sync with Kafka), recreates the topic with 3 partitions and reapplies the mappings.
Kibana objects are kept.
