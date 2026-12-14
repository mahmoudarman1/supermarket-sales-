// Same package as the streaming job.
package com.supermarket

// Spark SQL data types used to describe the JSON fields.
import org.apache.spark.sql.types.{DoubleType, IntegerType, StringType, StructField, StructType}

// One sales event (one invoice line of Online Retail II) as a Scala type, for reference.
case class Sale(
    transaction_id: String, // "Invoice-lineNumber", unique per line.
    branch_id: String,      // Customer country (plays the role of a branch).
    terminal_id: String,    // Sales channel: always "ONLINE".
    cashier_id: String,     // Customer ID, or "GUEST".
    product_id: String,     // Stock code.
    product_name: String,   // Product description.
    quantity: Int,          // Units (negative = return).
    unit_price: Double,     // Price per unit in GBP.
    total: Double,          // quantity * unit_price.
    timestamp: String       // Invoice date/time, ISO-8601 (event time).
)

// The schema Spark uses to parse the JSON messages read from Kafka.
object SalesSchema {
  // A struct with one field per JSON key; nullable = missing keys become null instead of failing.
  val schema: StructType = StructType(Seq(
    StructField("transaction_id", StringType, nullable = true), // Text id.
    StructField("branch_id", StringType, nullable = true),      // Country.
    StructField("terminal_id", StringType, nullable = true),    // Channel.
    StructField("cashier_id", StringType, nullable = true),     // Customer.
    StructField("product_id", StringType, nullable = true),     // Stock code.
    StructField("product_name", StringType, nullable = true),   // Description.
    StructField("quantity", IntegerType, nullable = true),      // Whole units.
    StructField("unit_price", DoubleType, nullable = true),     // Decimal price.
    StructField("total", DoubleType, nullable = true),          // Decimal line total.
    StructField("timestamp", StringType, nullable = true)       // Kept as text; cast to timestamp where needed.
  ))
}
