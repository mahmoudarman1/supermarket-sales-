// Same package as the streaming job.
package com.supermarket

// Builds the Elasticsearch URL.
import java.net.URI
// Java's built-in HTTP client (no extra library needed).
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
// UTF-8 encoding for the request body.
import java.nio.charset.StandardCharsets

// Column = a column expression; DataFrame = a distributed table.
import org.apache.spark.sql.{Column, DataFrame}
// Spark SQL functions used to build document ids and JSON.
import org.apache.spark.sql.functions.{col, concat_ws, lit, struct, to_json, unix_timestamp}

// Growable list used to collect bulk lines.
import scala.collection.mutable.ArrayBuffer

// Writes Spark results into Elasticsearch with the _bulk API.
object ElasticsearchWriter {

  // Elasticsearch address (from docker-compose).
  private val ElasticsearchUrl = "http://localhost:9200"
  // Documents per bulk request.
  private val BulkSize = 500

  // Sends one _bulk request (newline-delimited JSON: action line, document line, ...).
  private def sendBulk(
      // Reused HTTP client.
      client: HttpClient,
      // Alternating action and document lines.
      lines: Seq[String]
  ): Unit = {
    // Nothing to send.
    if (lines.isEmpty) return

    // Join lines with "\n"; the bulk API also requires a final newline.
    val body = lines.mkString("", "\n", "\n")

    // Build the HTTP request.
    val request = HttpRequest.newBuilder()
      // POST http://localhost:9200/_bulk
      .uri(URI.create(s"$ElasticsearchUrl/_bulk"))
      // Content type required by the bulk API.
      .header("Content-Type", "application/x-ndjson")
      // HTTP method and body.
      .POST(HttpRequest.BodyPublishers.ofString(
        // The NDJSON body.
        body,
        // Encoded as UTF-8.
        StandardCharsets.UTF_8
      ))
      // Finish building.
      .build()

    // Send the request and wait for the response.
    val response = client.send(
      // The request built above.
      request,
      // Read the response body as a String.
      HttpResponse.BodyHandlers.ofString()
    )

    // Fail on HTTP errors, or when any single document was rejected ("errors":true).
    if (response.statusCode() < 200 ||
        response.statusCode() >= 300 ||
        response.body().contains("\"errors\":true")) {
      // Stop the batch so Spark retries it (writes are idempotent thanks to fixed ids).
      throw new RuntimeException(
        // Include Elasticsearch's answer to see what went wrong.
        s"Elasticsearch bulk request failed: ${response.body()}"
      )
    }
  }

  // Escapes backslashes and quotes so a text value is safe inside a JSON string.
  private def jsonEscape(value: String): String =
    // null becomes an empty string.
    if (value == null) "" else value.replace("\\", "\\\\").replace("\"", "\\\"")

  // Indexes every row of a DataFrame as one document, with a fixed id so re-runs overwrite instead of duplicating.
  private def writeDataFrame(df: DataFrame, index: String, idColumn: Column): Unit = {
    // Two columns: the document id and the whole row as JSON.
    val documents = df.select(
      // The id expression, as text.
      idColumn.cast("string").as("_doc_id"),
      // All columns packed into one JSON string.
      to_json(struct(df.columns.map(col): _*)).as("document")
    )

    // Runs in parallel, once per partition, on the executors.
    documents.rdd.foreachPartition { rows =>
      // One HTTP client per partition.
      val client = HttpClient.newHttpClient()
      // Lines waiting to be sent.
      val buffer = ArrayBuffer[String]()

      // For every document...
      rows.foreach { row =>
        // ...add the action line (target index + id)...
        buffer += s"""{"index":{"_index":"$index","_id":"${jsonEscape(row.getString(0))}"}}"""
        // ...and the document line.
        buffer += row.getString(1)

        // Buffer holds BulkSize documents (2 lines each): send it.
        if (buffer.size >= BulkSize * 2) {
          // Send the full buffer.
          sendBulk(client, buffer.toSeq)
          // Start a new buffer.
          buffer.clear()
        }
      }

      // Send whatever is left.
      if (buffer.nonEmpty) {
        // Final, partial bulk request.
        sendBulk(client, buffer.toSeq)
      }
    }
  }

  // Saves clean sales; id = transaction_id ("Invoice-lineNumber").
  def writeTransactions(sales: DataFrame): Unit = {
    // Bulk-write into sales-transactions.
    writeDataFrame(sales, "sales-transactions", col("transaction_id"))
    // Log progress.
    println("Sales transactions indexed in Elasticsearch.")
  }

  // Saves window aggregates; id = "duration|country|windowStart", so each update of a window overwrites it.
  def writeBranchWindows(windows: DataFrame, windowDuration: String): Unit =
    // Bulk-write into sales-by-branch-window.
    writeDataFrame(
      // The updated windows.
      windows,
      // Target index.
      "sales-by-branch-window",
      // Join the id parts with "|".
      concat_ws(
        // Separator.
        "|",
        // e.g. "1 day".
        lit(windowDuration),
        // Country.
        col("branch_id"),
        // Window start as seconds since 1970.
        unix_timestamp(col("window_start")).cast("string")
      )
    )

  // Saves one sketch-vs-exact comparison; id = batch number.
  def writeCmsEvaluation(e: CmsEvaluation): Unit = {
    // Wall-clock time when the result was computed.
    val computedAt = java.time.Instant.now().toString
    // Build the JSON document by hand (all fields are numbers or safe strings).
    val document =
      // Batch, times and row count.
      s"""{"batch_id":${e.batchId},"event_time":"${e.eventTime}","computed_at":"$computedAt","rows":${e.rows},""" +
        // Distinct products and N.
        s""""distinct_products":${e.distinctProducts},"total_units":${e.totalUnits},""" +
        // Sketch dimensions.
        s""""sketch_width":${e.sketchWidth},"sketch_depth":${e.sketchDepth},""" +
        // Parameters and bound.
        s""""relative_error":${e.relativeError},"confidence":${e.confidence},"error_bound":${e.errorBound},""" +
        // Sketch memory.
        s""""sketch_bytes":${e.sketchBytes},"sketch_heap_bytes":${e.sketchHeapBytes},""" +
        // Exact memory and both running times.
        s""""exact_heap_bytes":${e.exactHeapBytes},"sketch_ms":${e.sketchMillis},"exact_ms":${e.exactMillis},""" +
        // Absolute errors.
        s""""mean_abs_error":${e.meanAbsError},"max_abs_error":${e.maxAbsError},""" +
        // Relative error and bound check.
        s""""mean_relative_error":${e.meanRelativeError},"within_bound_ratio":${e.withinBoundRatio},""" +
        // Top-10 overlap.
        s""""top_overlap":${e.topOverlap}}"""
    // Send it as a one-document bulk request.
    sendBulk(
      // New HTTP client (runs on the driver).
      HttpClient.newHttpClient(),
      // Action line + document line.
      Seq(s"""{"index":{"_index":"cms-evaluation","_id":"${e.batchId}"}}""", document)
    )
  }

  // Saves the sketch's top 10 products of a batch; id = "batch-product".
  def writeTopProducts(
      // (product_id, product_name, estimated units), best first.
      topProducts: Array[(String, String, Long)],
      // Micro-batch number.
      batchId: Long,
      // Latest event time in the batch.
      eventTime: String
  ): Unit = {

    // HTTP client for this request.
    val client = HttpClient.newHttpClient()
    // Bulk lines.
    val lines = ArrayBuffer[String]()
    // Wall-clock time of this computation.
    val computedAt = java.time.Instant.now().toString

    // For each product with its position (0-based index)...
    topProducts.zipWithIndex.foreach { case ((productId, productName, estimatedUnits), index) =>

      // The document: batch, times, rank (1-based), product and estimate.
      val document =
        s"""{"batch_id":$batchId,"event_time":"$eventTime","computed_at":"$computedAt","rank":${index + 1},"product_id":"${jsonEscape(productId)}","product_name":"${jsonEscape(productName)}","estimated_units_sold":$estimatedUnits,"approximate":true}"""

      // The action line: index name and fixed id.
      val action =
        s"""{"index":{"_index":"cms-top-products","_id":"$batchId-${jsonEscape(productId)}"}}"""

      // Add the action line.
      lines += action
      // Add the document line.
      lines += document
    }

    // Send all 10 documents in one request.
    sendBulk(client, lines.toSeq)

    // Log progress.
    println(s"Count-Min Sketch results saved for batch $batchId.")
  }
}
