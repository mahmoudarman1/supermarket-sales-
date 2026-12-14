// Package (namespace) that holds all classes of this Spark project.
package com.supermarket

// DataFrame = a distributed table; SparkSession = the entry point to Spark SQL.
import org.apache.spark.sql.{DataFrame, SparkSession}
// Spark SQL column functions used below (column reference, aggregations, JSON parsing, windows).
import org.apache.spark.sql.functions.{col, count, current_timestamp, from_json, lit, max, min, sum, window}
// Storage levels decide where a cached DataFrame is kept (memory, disk, ...).
import org.apache.spark.storage.StorageLevel
// Spark utility that estimates how many bytes a JVM object takes in memory.
import org.apache.spark.util.SizeEstimator
// Spark's built-in Count-Min Sketch (probabilistic frequency counter).
import org.apache.spark.util.sketch.CountMinSketch

// Matches "normal" exceptions only (not fatal JVM errors like OutOfMemoryError).
import scala.util.control.NonFatal

// Main Spark Structured Streaming application: Kafka -> cleaning -> sketch/windows -> Elasticsearch.
object SupermarketStreaming {

  // ---------------- Count-Min Sketch parameters ----------------
  // Target relative error eps: estimates may exceed the truth by at most eps * N (N = total units in the batch).
  private val CmsRelativeError = 0.01
  // Probability that the eps * N guarantee holds (so it fails at most 1% of the time).
  private val CmsConfidence = 0.99
  // Fixed hash seed so every partition builds compatible (mergeable) sketches.
  private val CmsSeed = 42
  // How many top products to report per micro-batch.
  private val TopProductsLimit = 10
  // With these values Spark builds width = ceil(2/eps) = 200 and depth = ceil(-log2(1-conf)) = 7 counters.

  // ---------------- Windowed aggregation parameters ----------------
  // Length of each tumbling event-time window (one row per country per day); override with WINDOW_DURATION.
  private val WindowDuration = sys.env.getOrElse("WINDOW_DURATION", "1 day")
  // How late an event may arrive and still be counted; override with WATERMARK_DELAY.
  private val WatermarkDelay = sys.env.getOrElse("WATERMARK_DELAY", "1 hour")

  // ---------------- Data cleaning ----------------
  // Regex of stock codes that are services or bookkeeping, not products
  // (postage, carriage, manual entries, discounts, fees, vouchers, tests). (?i) = ignore case.
  // Package-visible so the Spark SQL batch job (SalesBatchAnalytics) cleans with the same rule.
  private[supermarket] val NonProductCodes =
    "(?i)^(POST|DOT|C2|M|D|S|B|CRUK|PADS|AMAZONFEE|BANK CHARGES|ADJUST.*|TEST.*|GIFT_.*)$"

  // Folder where Spark saves streaming progress (Kafka offsets + window state); override with CHECKPOINT_DIR.
  private val CheckpointRoot =
    sys.env.getOrElse("CHECKPOINT_DIR", "../runtime/checkpoints")

  // Program entry point (run with `sbt run`).
  def main(args: Array[String]): Unit = {
    // Declared outside try so the finally block can stop it.
    var spark: SparkSession = null

    try {
      // Start (or reuse) a Spark session.
      spark = SparkSession.builder()
        // Name shown in the Spark UI (http://localhost:4040).
        .appName("SupermarketStreaming")
        // Run locally using all CPU cores.
        .master("local[*]")
        // Talk to the driver over the loopback address, which never changes
        // (the Wi-Fi IP changes after sleep or a network switch and would kill the job).
        .config("spark.driver.host", "127.0.0.1")
        // Listen only on the loopback address for the same reason.
        .config("spark.driver.bindAddress", "127.0.0.1")
        // Tolerate many missed executor heartbeats (default 60) instead of exiting, e.g. after the laptop sleeps.
        .config("spark.executor.heartbeat.maxFailures", "1000")
        // Interpret and print all timestamps in UTC.
        .config("spark.sql.session.timeZone", "UTC")
        // Use 4 partitions after shuffles (default 200 is too many for one machine).
        .config("spark.sql.shuffle.partitions", "4")
        // Create the session.
        .getOrCreate()

      // Only print warnings and errors, not Spark's INFO logs.
      spark.sparkContext.setLogLevel("WARN")

      // Define a streaming source that reads from Kafka.
      val kafkaMessages = spark.readStream
        // Use the Kafka connector (spark-sql-kafka-0-10).
        .format("kafka")
        // Address of the Kafka broker started by docker-compose.
        .option("kafka.bootstrap.servers", "localhost:9092")
        // Topic the replay producer writes to.
        .option("subscribe", "sales-events")
        // On a fresh checkpoint, start from the first message in the topic.
        .option("startingOffsets", "earliest")
        // At most this many events per micro-batch, so the dashboard grows in steady steps
        // instead of one big jump when a backlog is waiting (override with MAX_OFFSETS_PER_TRIGGER).
        .option("maxOffsetsPerTrigger", sys.env.getOrElse("MAX_OFFSETS_PER_TRIGGER", "20000"))
        // Build the streaming DataFrame (columns: key, value, topic, partition, offset, timestamp...).
        .load()

      // Kafka values are bytes: convert them to a JSON string column.
      val jsonMessages = kafkaMessages.selectExpr("CAST(value AS STRING) AS json_value")
      // Parse the JSON into typed columns (transaction_id, product_id, quantity, ...).
      val sales = parseSales(jsonMessages)

      // ---- Query 1: index every clean sale + Count-Min Sketch per micro-batch ----
      sales.writeStream
        // Name shown in the Spark UI and logs.
        .queryName("transactions-and-cms")
        // Each micro-batch only contains the new rows.
        .outputMode("append")
        // Where this query remembers which Kafka offsets it already processed.
        .option("checkpointLocation", s"$CheckpointRoot/transactions-cms")
        // Run our own code on every micro-batch.
        .foreachBatch { (batch: DataFrame, batchId: Long) =>
          // Clean, index, sketch and evaluate this batch.
          processMicroBatch(batch, batchId)
        }
        // Start the query in the background.
        .start()

      // ---- Query 2: stateful windowed aggregation with a watermark ----
      branchWindows(sales).writeStream
        // Name shown in the Spark UI and logs.
        .queryName("branch-windows")
        // Each trigger emits only the windows whose totals changed.
        .outputMode("update")
        // Separate checkpoint: stores offsets AND the open windows' running totals.
        .option("checkpointLocation", s"$CheckpointRoot/branch-windows")
        // Run our own code on every batch of updated windows.
        .foreachBatch { (batch: DataFrame, batchId: Long) =>
          // Skip empty triggers.
          if (!batch.isEmpty) {
            // Upsert the updated windows into Elasticsearch.
            ElasticsearchWriter.writeBranchWindows(batch, WindowDuration)
            // Log progress to the console.
            println(s"Window batch $batchId: ${batch.count()} country windows updated.")
          }
        }
        // Start the query in the background.
        .start()

      // Block here until one of the two queries stops or fails.
      spark.streams.awaitAnyTermination()
    } catch {
      // Any normal exception: report it, then rethrow so the program exits with an error.
      case NonFatal(error) =>
        // Print a short message to standard error.
        System.err.println(s"Streaming application failed: ${error.getMessage}")
        // Re-throw to keep the full stack trace.
        throw error
    } finally {
      // Always release Spark resources, even after an error.
      if (spark != null) spark.stop()
    }
  }

  // Turns the JSON string column into one typed column per field.
  private def parseSales(jsonMessages: DataFrame): DataFrame = {
    // Add a struct column "sale" parsed from the JSON text.
    val withParsedSale = jsonMessages.withColumn(
      // Name of the new struct column.
      "sale",
      // Parse JSON into a struct.
      from_json(
        // The JSON text to parse.
        col("json_value"),
        // Expected fields and types (see SalesSchema.scala).
        SalesSchema.schema,
        // PERMISSIVE: malformed records become nulls instead of crashing the stream.
        Map("mode" -> "PERMISSIVE")
      )
    )

    // Flatten the struct: one top-level column per field.
    withParsedSale.select(
      // Unique id of the invoice line ("Invoice-lineNumber").
      col("sale.transaction_id").as("transaction_id"),
      // Customer country (used as the "branch" dimension).
      col("sale.branch_id").as("branch_id"),
      // Sales channel ("ONLINE" for this dataset).
      col("sale.terminal_id").as("terminal_id"),
      // Customer ID ("GUEST" when unknown).
      col("sale.cashier_id").as("cashier_id"),
      // Product stock code.
      col("sale.product_id").as("product_id"),
      // Product description.
      col("sale.product_name").as("product_name"),
      // Units on this line (negative for returns).
      col("sale.quantity").as("quantity"),
      // Price per unit in GBP.
      col("sale.unit_price").as("unit_price"),
      // quantity * unit_price.
      col("sale.total").as("total"),
      // Original invoice date/time (event time), as an ISO-8601 string.
      col("sale.timestamp").as("timestamp")
    )
  }

  // Keeps only real, positive product sales (the cleaning step).
  private def validRows(sales: DataFrame): DataFrame =
    sales.filter(
      // Must have a transaction id...
      col("transaction_id").isNotNull &&
        // ...that is not empty.
        col("transaction_id") =!= "" &&
        // Must have a product code.
        col("product_id").isNotNull &&
        // Must have a quantity...
        col("quantity").isNotNull &&
        // ...greater than zero: drops returns/cancellations (negative quantities).
        col("quantity") > 0 &&
        // Must have a price...
        col("unit_price").isNotNull &&
        // ...greater than zero: drops free items and bad-debt adjustments.
        col("unit_price") > 0 &&
        // Must not be a service/bookkeeping code (postage, fees, ...).
        !col("product_id").rlike(NonProductCodes)
    )

  // Revenue, units and transactions per country in tumbling event-time windows (stateful query).
  private def branchWindows(sales: DataFrame): DataFrame =
    // Start from the cleaned sales.
    validRows(sales)
      // Convert the ISO text timestamp into a real timestamp column.
      .withColumn("event_time", col("timestamp").cast("timestamp"))
      // Windows need a valid time and a country.
      .filter(col("event_time").isNotNull && col("branch_id").isNotNull)
      // Watermark: windows older than (latest event time - delay) are final; their state is dropped.
      .withWatermark("event_time", WatermarkDelay)
      // Group by fixed time window AND country.
      .groupBy(window(col("event_time"), WindowDuration), col("branch_id"))
      // Aggregates computed for each (window, country).
      .agg(
        // Money earned in the window.
        sum("total").as("revenue"),
        // Units sold in the window.
        sum("quantity").as("units_sold"),
        // Number of invoice lines in the window.
        count("*").as("transactions")
      )
      // Shape the output document.
      .select(
        // Window length, e.g. "1 day" (part of the document id).
        lit(WindowDuration).as("window_duration"),
        // Window start time.
        col("window.start").as("window_start"),
        // Window end time.
        col("window.end").as("window_end"),
        // Country.
        col("branch_id"),
        // Revenue in the window.
        col("revenue"),
        // Units in the window.
        col("units_sold"),
        // Lines in the window.
        col("transactions"),
        // When Spark last updated this window.
        current_timestamp().as("updated_at")
      )

  // Work done for every micro-batch of query 1.
  private def processMicroBatch(batch: DataFrame, batchId: Long): Unit = {
    // Nothing new arrived: do nothing.
    if (batch.isEmpty) return

    // Clean the batch and cache it, because it is used several times below.
    val validSales = validRows(batch).persist(StorageLevel.MEMORY_ONLY)

    try {
      // Every row was filtered out (e.g. only returns): skip the sketch.
      if (validSales.isEmpty) {
        // Log why the batch was skipped.
        println(s"Micro-batch $batchId: no valid sales rows; skipping Count-Min Sketch.")
        // Leave the method (finally still runs).
        return
      }

      // Save every clean sale to the sales-transactions index.
      ElasticsearchWriter.writeTransactions(validSales)

      // Find the latest event time in this batch (to place CMS results on the 2009-2011 timeline).
      val eventTimeRow = validSales.agg(max(col("timestamp").cast("timestamp"))).first()
      // Use it as an ISO string; fall back to "now" if no row had a valid time.
      val eventTime =
        // No valid timestamp in the batch: use the current time.
        if (eventTimeRow.isNullAt(0)) java.time.Instant.now().toString
        // Otherwise use the batch's latest event time.
        else eventTimeRow.getTimestamp(0).toInstant.toString

      // Start a timer for the sketch.
      val sketchStart = System.nanoTime()
      // Build one Count-Min Sketch of units per product for the whole batch.
      val mergedSketchBytes = createMergedSketch(validSales)
      // Elapsed sketch time in milliseconds.
      val sketchMillis = (System.nanoTime() - sketchStart) / 1e6

      // Estimate units per product with the sketch, keep the top 10 and save them.
      val topProducts = displayTopProducts(validSales, mergedSketchBytes, batchId, eventTime)
      // Compare the sketch with exact counts (error, memory, time) and save the result.
      evaluateSketch(validSales, mergedSketchBytes, sketchMillis, topProducts, batchId, eventTime)
    } finally {
      // Free the cached batch.
      validSales.unpersist()
    }
  }

  // Builds one sketch per partition in parallel, then merges them into one (returned as bytes).
  private def createMergedSketch(validSales: DataFrame): Array[Byte] = {
    // Copy settings to local values so Spark ships plain numbers to executors, not the whole object.
    val relativeError = CmsRelativeError
    // Same for confidence.
    val confidence = CmsConfidence
    // Same for the seed.
    val seed = CmsSeed

    // One serialized sketch per partition.
    val partitionSketches = validSales
      // Only the two columns the sketch needs.
      .select("product_id", "quantity")
      // Switch to the RDD API to run custom code per partition.
      .rdd
      // Runs once for each partition.
      .mapPartitions { rows =>
        // Empty sketch for this partition.
        val sketch = CountMinSketch.create(relativeError, confidence, seed)
        // For every sale in the partition...
        rows.foreach { row =>
          // ...add its quantity to the product's counters.
          sketch.addString(row.getString(0), row.getInt(1).toLong)
        }
        // Return the sketch as bytes (sketches are sent between machines this way).
        Iterator.single(sketch.toByteArray)
      }

    // Merge all partition sketches pairwise in a tree (fewer bytes go to the driver at once).
    partitionSketches.treeReduce { (leftBytes, rightBytes) =>
      // Rebuild the left sketch from bytes.
      val mergedSketch = CountMinSketch.readFrom(leftBytes)
      // Add the right sketch's counters into it (same width, depth and seed are required).
      mergedSketch.mergeInPlace(CountMinSketch.readFrom(rightBytes))
      // Return the merged sketch as bytes.
      mergedSketch.toByteArray
    }
  }

  // Estimates units for every product in the batch from the sketch, keeps the top 10, saves and prints them.
  private def displayTopProducts(
      // Clean sales of this batch.
      validSales: DataFrame,
      // The merged sketch.
      sketchBytes: Array[Byte],
      // Micro-batch number.
      batchId: Long,
      // Latest event time in the batch.
      eventTime: String
  ): Array[(String, String, Long)] = {
    // Send the sketch once to every executor (instead of once per task).
    val broadcastSketch = validSales.sparkSession.sparkContext.broadcast(sketchBytes)

    try {
      // (product_id, product_name, estimated units) for every product in the batch.
      val candidateEstimates = validSales
        // Each product id exactly once (one stock code can have several descriptions in the data,
        // and distinct() on (id, name) would let the same id take two top-10 places).
        .groupBy("product_id")
        // Keep one name per id: the alphabetically smallest non-null one, so the choice is deterministic.
        .agg(min("product_name").as("product_name"))
        // Switch to the RDD API.
        .rdd
        // Runs once per partition.
        .mapPartitions { products =>
          // Rebuild the sketch once per partition.
          val batchSketch = CountMinSketch.readFrom(broadcastSketch.value)
          // For each product in the partition...
          products.map { product =>
            // Its stock code.
            val id = product.getString(0)
            // ...return (code, name, estimated units from the sketch).
            (id, product.getString(1), batchSketch.estimateCount(id))
          }
        }

      // The 10 products with the highest estimated units.
      val topProducts = candidateEstimates.takeOrdered(TopProductsLimit)(
        // Order by estimated units, largest first.
        Ordering.by[(String, String, Long), Long](_._3).reverse
      )

      // Save them to the cms-top-products index.
      ElasticsearchWriter.writeTopProducts(topProducts, batchId, eventTime)

      // Print a header line to the console.
      println(s"Micro-batch $batchId: approximate top $TopProductsLimit products by units sold")
      // Print one line per top product.
      topProducts.foreach { case (productId, productName, estimatedUnits) =>
        // Code, name and estimate.
        println(s"  $productId ($productName): estimated_units_sold=$estimatedUnits (approximate)")
      }
      // Return the top products to the caller (used by evaluateSketch).
      topProducts
    } finally {
      // Remove the broadcast copy from executors.
      broadcastSketch.destroy()
    }
  }

  // Compares the sketch with exact counts for this batch (error, memory, time) and saves the result.
  private def evaluateSketch(
      // Clean sales of this batch.
      validSales: DataFrame,
      // The merged sketch.
      sketchBytes: Array[Byte],
      // How long building the sketch took.
      sketchMillis: Double,
      // The sketch's top 10.
      approxTop: Array[(String, String, Long)],
      // Micro-batch number.
      batchId: Long,
      // Latest event time in the batch.
      eventTime: String
  ): Unit = {
    // Start a timer for the exact method.
    val exactStart = System.nanoTime()
    // Exact units per product, computed the normal way.
    val exactCounts: Map[String, Long] = validSales
      // One group per product.
      .groupBy("product_id")
      // Exact total units per product.
      .agg(sum("quantity").as("units"))
      // Bring the results to the driver.
      .collect()
      // Turn each row into (product_id -> units).
      .map(row => row.getString(0) -> row.getLong(1))
      // Build a Map.
      .toMap
    // Elapsed exact time in milliseconds.
    val exactMillis = (System.nanoTime() - exactStart) / 1e6

    // Rebuild the sketch to query it.
    val sketch = CountMinSketch.readFrom(sketchBytes)
    // N = total units added to the sketch.
    val totalUnits = sketch.totalCount()
    // Theoretical maximum overestimate: eps * N.
    val errorBound = CmsRelativeError * totalUnits

    // (overestimate, exact) for every product; a CMS never underestimates, so overestimate >= 0.
    val errors = exactCounts.toSeq.map { case (id, exact) =>
      // Sketch estimate minus the exact value.
      (sketch.estimateCount(id) - exact, exact)
    }
    // Absolute errors as doubles.
    val absErrors = errors.map(_._1.toDouble)
    // Average overestimate (units).
    val meanAbsError = absErrors.sum / absErrors.size
    // Largest overestimate (units).
    val maxAbsError = absErrors.max
    // Average of (overestimate / exact): large for rarely sold products.
    val meanRelativeError = errors.map { case (e, exact) => e.toDouble / exact }.sum / errors.size
    // Share of products whose error respects the eps * N guarantee.
    val withinBound = errors.count(_._1 <= errorBound).toDouble / errors.size

    // The exact top 10 product codes.
    val exactTop = exactCounts.toSeq.sortBy(-_._2).take(TopProductsLimit).map(_._1).toSet
    // The sketch's top 10 product codes.
    val approxTopIds = approxTop.map(_._1).toSet
    // Share of the exact top 10 that the sketch also found.
    val topOverlap =
      // No products: count as a perfect match.
      if (exactTop.isEmpty) 1.0
      // Otherwise: size of the intersection / size of the exact top 10.
      else exactTop.intersect(approxTopIds).size.toDouble / exactTop.size

    // Collect every measurement into one record.
    val evaluation = CmsEvaluation(
      // Micro-batch number.
      batchId = batchId,
      // Latest event time in the batch.
      eventTime = eventTime,
      // Number of clean rows.
      rows = validSales.count(),
      // Number of different products.
      distinctProducts = exactCounts.size,
      // N.
      totalUnits = totalUnits,
      // Counters per row of the sketch (200).
      sketchWidth = sketch.width(),
      // Rows (hash functions) of the sketch (7).
      sketchDepth = sketch.depth(),
      // eps.
      relativeError = CmsRelativeError,
      // Confidence.
      confidence = CmsConfidence,
      // eps * N.
      errorBound = errorBound,
      // Serialized sketch size.
      sketchBytes = sketchBytes.length.toLong,
      // Sketch size in JVM memory.
      sketchHeapBytes = SizeEstimator.estimate(sketch),
      // Exact map size in JVM memory.
      exactHeapBytes = SizeEstimator.estimate(exactCounts),
      // Sketch time.
      sketchMillis = sketchMillis,
      // Exact time.
      exactMillis = exactMillis,
      // Mean absolute error.
      meanAbsError = meanAbsError,
      // Max absolute error.
      maxAbsError = maxAbsError,
      // Mean relative error.
      meanRelativeError = meanRelativeError,
      // Share within the bound.
      withinBoundRatio = withinBound,
      // Top-10 overlap.
      topOverlap = topOverlap
    )

    // Save the record to the cms-evaluation index.
    ElasticsearchWriter.writeCmsEvaluation(evaluation)

    // Print a one-line summary to the console.
    println(
      // Errors and bound.
      f"  CMS vs exact: mean abs err=$meanAbsError%.2f, max abs err=$maxAbsError%.0f " +
        // Bound and top-10 overlap.
        f"(bound ${errorBound}%.1f), top-$TopProductsLimit overlap=${topOverlap * 100}%.0f%%, " +
        // Running times.
        f"sketch ${sketchMillis}%.0f ms / exact ${exactMillis}%.0f ms"
    )
  }
}

// One Count-Min Sketch vs exact comparison for one micro-batch (one document in cms-evaluation).
case class CmsEvaluation(
    batchId: Long,             // Micro-batch number.
    eventTime: String,         // Latest event time in the batch (ISO-8601).
    rows: Long,                // Clean rows in the batch.
    distinctProducts: Int,     // Different products in the batch.
    totalUnits: Long,          // N = total units counted.
    sketchWidth: Int,          // Counters per sketch row.
    sketchDepth: Int,          // Number of sketch rows (hash functions).
    relativeError: Double,     // eps.
    confidence: Double,        // Confidence of the guarantee.
    errorBound: Double,        // eps * N.
    sketchBytes: Long,         // Serialized sketch size (bytes).
    sketchHeapBytes: Long,     // Sketch size in memory (bytes).
    exactHeapBytes: Long,      // Exact map size in memory (bytes).
    sketchMillis: Double,      // Sketch running time (ms).
    exactMillis: Double,       // Exact running time (ms).
    meanAbsError: Double,      // Mean overestimate (units).
    maxAbsError: Double,       // Max overestimate (units).
    meanRelativeError: Double, // Mean overestimate / exact.
    withinBoundRatio: Double,  // Share of estimates within eps * N.
    topOverlap: Double         // Share of the exact top 10 found by the sketch.
)
