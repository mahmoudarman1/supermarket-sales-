// Package (namespace) that holds all classes of this Spark project.
package com.supermarket

// DataFrame = a distributed table; SparkSession = the entry point to Spark SQL.
import org.apache.spark.sql.{DataFrame, SparkSession}
// Spark SQL data types used to declare the CSV schema.
import org.apache.spark.sql.types.{DoubleType, IntegerType, StringType, StructField, StructType, TimestampType}

// Matches "normal" exceptions only (not fatal JVM errors like OutOfMemoryError).
import scala.util.control.NonFatal

// Spark SQL batch job: reads the stored dataset once and answers the project's questions with SQL.
// Run with: scripts/run_batch.sh   (or: cd spark && sbt "runMain com.supermarket.SalesBatchAnalytics")
object SalesBatchAnalytics {

  // Dataset file written by the replay source (override with DATA_FILE).
  private val DataFile = sys.env.getOrElse("DATA_FILE", "../data/online_retail_ii.csv")
  // Folder for the result tables, one CSV folder per query (override with BATCH_OUTPUT_DIR).
  private val OutputDir = sys.env.getOrElse("BATCH_OUTPUT_DIR", "../runtime/batch-results")

  // Explicit schema of the CSV, so Spark does not have to guess (and guess wrong) the types.
  private val CsvSchema = StructType(Seq(
    // Invoice number; a leading "C" marks a cancellation.
    StructField("Invoice", StringType),
    // Product code.
    StructField("StockCode", StringType),
    // Product name.
    StructField("Description", StringType),
    // Units on the line (negative for returns).
    StructField("Quantity", IntegerType),
    // Invoice date and time, e.g. 2009-12-01T07:45:00.
    StructField("InvoiceDate", TimestampType),
    // Unit price in GBP.
    StructField("Price", DoubleType),
    // Customer number (empty for guests).
    StructField("Customer ID", StringType),
    // Customer country.
    StructField("Country", StringType)
  ))

  // Program entry point.
  def main(args: Array[String]): Unit = {
    // Declared outside try so the finally block can stop it.
    var spark: SparkSession = null

    try {
      // Start a local Spark session for this batch job.
      spark = SparkSession.builder()
        // Name shown in the Spark UI.
        .appName("SalesBatchAnalytics")
        // Run locally using all CPU cores.
        .master("local[*]")
        // Talk to the driver over the loopback address (stable across network changes).
        .config("spark.driver.host", "127.0.0.1")
        // Listen only on the loopback address.
        .config("spark.driver.bindAddress", "127.0.0.1")
        // Interpret and print all timestamps in UTC (same as the streaming job).
        .config("spark.sql.session.timeZone", "UTC")
        // 4 partitions after shuffles is plenty for one machine.
        .config("spark.sql.shuffle.partitions", "4")
        // Create the session.
        .getOrCreate()

      // Only print warnings and errors, not Spark's INFO logs.
      spark.sparkContext.setLogLevel("WARN")

      // Read the stored dataset and register the SQL views every query uses.
      registerViews(spark)

      // Each query: a name (also the output folder) and the SQL that answers one question.
      val queries = Seq(
        // Check: batch totals must equal what the streaming job stored in Elasticsearch.
        "totals" -> TotalsSql,
        // Question 1: best products by revenue.
        "top_products_by_revenue" -> TopProductsByRevenueSql,
        // Question 1: best products by units.
        "top_products_by_units" -> TopProductsByUnitsSql,
        // Question 2: weakest countries by revenue and by units.
        "weakest_countries" -> WeakestCountriesSql,
        // Question 3: revenue per month with month-over-month change.
        "monthly_revenue" -> MonthlyRevenueSql,
        // Cancellations matched to the sales they cancel: net instead of gross.
        "top_products_net_of_returns" -> NetOfReturnsSql
      )

      // Run every query in order.
      queries.foreach { case (name, sql) =>
        // Run the SQL; the result is a DataFrame.
        val result = spark.sql(sql)
        // Print a header for this result.
        println(s"\n=== $name ===")
        // Print up to 25 rows without cutting long product names.
        result.show(25, truncate = false)
        // Save the result as one CSV file with a header.
        save(result, name)
      }

      // Tell the user where the files are.
      println(s"\nResults written to $OutputDir/<query>/part-*.csv")
      // Stop Spark now, while sbt still has the job's libraries in place (avoids a noisy shutdown error).
      spark.stop()
      // Mark it stopped so the finally block does not stop it twice.
      spark = null
    } catch {
      // Any normal exception: report it, then rethrow so the program exits with an error.
      case NonFatal(error) =>
        // Print a short message to standard error.
        System.err.println(s"Batch job failed: ${error.getMessage}")
        // Re-throw to keep the full stack trace.
        throw error
    } finally {
      // Always release Spark resources.
      if (spark != null) spark.stop()
    }
  }

  // Reads the CSV once and registers three SQL views: raw_lines, sales and returns.
  private def registerViews(spark: SparkSession): Unit = {
    // Read the dataset with the explicit schema.
    spark.read
      // The first line holds the column names.
      .option("header", "true")
      // Parse dates like 2009-12-01T07:45:00.
      .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss")
      // Use the schema above instead of inferring one.
      .schema(CsvSchema)
      // Load the file.
      .csv(DataFile)
      // Rename the column with a space so SQL can use it without quoting.
      .withColumnRenamed("Customer ID", "CustomerID")
      // Keep it in memory: every query reads it again.
      .cache()
      // Make it available to SQL as "raw_lines".
      .createOrReplaceTempView("raw_lines")

    // Clean product sales: the same rules as the streaming job, written in SQL.
    spark.sql(
      s"""
         |SELECT Invoice, StockCode, Description, Quantity, InvoiceDate, Price,
         |       CustomerID, Country, Quantity * Price AS Revenue
         |FROM raw_lines
         |WHERE Invoice IS NOT NULL AND StockCode IS NOT NULL
         |  AND Quantity > 0 AND Price > 0
         |  AND NOT StockCode RLIKE '${SupermarketStreaming.NonProductCodes}'
         |""".stripMargin)
      // Every query below reads "sales".
      .createOrReplaceTempView("sales")

    // Returns and cancellations of real products (negative quantity), as positive units.
    spark.sql(
      s"""
         |SELECT Invoice, StockCode, -Quantity AS ReturnedUnits, InvoiceDate, CustomerID, Country
         |FROM raw_lines
         |WHERE Quantity < 0 AND StockCode IS NOT NULL
         |  AND NOT StockCode RLIKE '${SupermarketStreaming.NonProductCodes}'
         |""".stripMargin)
      // Used by the net-of-returns query.
      .createOrReplaceTempView("returns")
  }

  // Writes one result table as a single CSV file (with header) under OutputDir/name.
  private def save(result: DataFrame, name: String): Unit =
    // One partition -> one part file, easy to open in a spreadsheet.
    result.coalesce(1)
      // Start a batch write.
      .write
      // Replace the results of an earlier run.
      .mode("overwrite")
      // First line = column names.
      .option("header", "true")
      // Write CSV into OutputDir/name/.
      .csv(s"$OutputDir/$name")

  // Overall totals of the clean sales (should match the streaming job's 1,015,071 lines and GBP 19,700,954).
  private val TotalsSql =
    """
      |SELECT COUNT(*)                        AS lines,
      |       COUNT(DISTINCT Invoice)         AS invoices,
      |       COUNT(DISTINCT StockCode)       AS products,
      |       COUNT(DISTINCT CustomerID)      AS customers,
      |       COUNT(DISTINCT Country)         AS countries,
      |       CAST(ROUND(SUM(Revenue), 2) AS DECIMAL(15, 2)) AS revenue_gbp,
      |       SUM(Quantity)                   AS units,
      |       MIN(InvoiceDate)                AS first_sale,
      |       MAX(InvoiceDate)                AS last_sale
      |FROM sales
      |""".stripMargin

  // Top 10 products by revenue; one name per product (alphabetically first), as in the streaming job.
  private val TopProductsByRevenueSql =
    """
      |SELECT StockCode                    AS product_id,
      |       MIN(Description)             AS product_name,
      |       ROUND(SUM(Revenue), 2)       AS revenue_gbp,
      |       SUM(Quantity)                AS units,
      |       COUNT(DISTINCT Invoice)      AS invoices
      |FROM sales
      |GROUP BY StockCode
      |ORDER BY revenue_gbp DESC, product_id
      |LIMIT 10
      |""".stripMargin

  // Top 10 products by units sold.
  private val TopProductsByUnitsSql =
    """
      |SELECT StockCode                    AS product_id,
      |       MIN(Description)             AS product_name,
      |       SUM(Quantity)                AS units,
      |       ROUND(SUM(Revenue), 2)       AS revenue_gbp,
      |       COUNT(DISTINCT Invoice)      AS invoices
      |FROM sales
      |GROUP BY StockCode
      |ORDER BY units DESC, product_id
      |LIMIT 10
      |""".stripMargin

  // The 5 weakest countries by revenue and by units, ranked with window functions.
  private val WeakestCountriesSql =
    """
      |WITH per_country AS (
      |  SELECT Country,
      |         ROUND(SUM(Revenue), 2)     AS revenue_gbp,
      |         SUM(Quantity)              AS units,
      |         COUNT(DISTINCT Invoice)    AS invoices
      |  FROM sales
      |  GROUP BY Country
      |), ranked AS (
      |  SELECT *,
      |         RANK() OVER (ORDER BY revenue_gbp ASC) AS revenue_rank_from_bottom,
      |         RANK() OVER (ORDER BY units ASC)       AS units_rank_from_bottom
      |  FROM per_country
      |)
      |SELECT * FROM ranked
      |WHERE revenue_rank_from_bottom <= 5 OR units_rank_from_bottom <= 5
      |ORDER BY revenue_rank_from_bottom
      |""".stripMargin

  // Revenue per month, its share from the UK, and the change from the month before (LAG window function).
  private val MonthlyRevenueSql =
    """
      |WITH monthly AS (
      |  SELECT DATE_FORMAT(InvoiceDate, 'yyyy-MM')                          AS month,
      |         ROUND(SUM(Revenue), 2)                                        AS revenue_gbp,
      |         ROUND(SUM(CASE WHEN Country = 'United Kingdom' THEN Revenue ELSE 0 END)
      |               / SUM(Revenue) * 100, 1)                                AS uk_share_pct,
      |         COUNT(DISTINCT Invoice)                                       AS invoices,
      |         COUNT(DISTINCT CustomerID)                                    AS customers
      |  FROM sales
      |  GROUP BY DATE_FORMAT(InvoiceDate, 'yyyy-MM')
      |)
      |SELECT *,
      |       ROUND((revenue_gbp / LAG(revenue_gbp) OVER (ORDER BY month) - 1) * 100, 1) AS change_vs_prev_month_pct
      |FROM monthly
      |ORDER BY month
      |""".stripMargin

  // Top 10 products by revenue after taking off the units their own buyers returned.
  // A return is matched to the same customer and product; at most the units that customer bought are
  // taken off, and at that customer's average price. Returns by guests cannot be matched.
  private val NetOfReturnsSql =
    """
      |WITH bought AS (
      |  SELECT CustomerID, StockCode,
      |         SUM(Quantity)  AS units,
      |         SUM(Revenue)   AS revenue
      |  FROM sales
      |  WHERE CustomerID IS NOT NULL
      |  GROUP BY CustomerID, StockCode
      |), returned AS (
      |  SELECT CustomerID, StockCode, SUM(ReturnedUnits) AS units
      |  FROM returns
      |  WHERE CustomerID IS NOT NULL
      |  GROUP BY CustomerID, StockCode
      |), matched AS (
      |  SELECT b.StockCode,
      |         LEAST(b.units, r.units)                     AS units,
      |         LEAST(b.units, r.units) * b.revenue / b.units AS revenue
      |  FROM bought b JOIN returned r
      |    ON b.CustomerID = r.CustomerID AND b.StockCode = r.StockCode
      |), gross AS (
      |  SELECT StockCode, MIN(Description) AS product_name,
      |         SUM(Quantity) AS units, SUM(Revenue) AS revenue
      |  FROM sales
      |  GROUP BY StockCode
      |), taken_off AS (
      |  SELECT StockCode, SUM(units) AS units, SUM(revenue) AS revenue
      |  FROM matched
      |  GROUP BY StockCode
      |)
      |SELECT g.StockCode                                           AS product_id,
      |       g.product_name,
      |       ROUND(g.revenue, 2)                                   AS gross_revenue_gbp,
      |       ROUND(g.revenue - COALESCE(t.revenue, 0), 2)          AS net_revenue_gbp,
      |       g.units                                               AS gross_units,
      |       g.units - COALESCE(t.units, 0)                        AS net_units,
      |       RANK() OVER (ORDER BY g.revenue DESC)                 AS gross_rank
      |FROM gross g LEFT JOIN taken_off t ON g.StockCode = t.StockCode
      |ORDER BY net_revenue_gbp DESC, product_id
      |LIMIT 10
      |""".stripMargin
}
