// Scala version used to compile the project (Spark 4 is built for Scala 2.13).
ThisBuild / scalaVersion := "2.13.18"
// Group name of the project (matches the code's package).
ThisBuild / organization := "com.supermarket"

// Project name (also used as the jar name).
name := "SupermarketStreaming"

// External libraries downloaded by sbt.
libraryDependencies ++= Seq(
  // Spark SQL: DataFrames, Structured Streaming, Count-Min Sketch.
  "org.apache.spark" %% "spark-sql" % "4.2.0",
  // Connector that lets Spark read from Kafka.
  "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.2.0",
)

// Two programs live in this project; plain `sbt run` starts the streaming job (scripts/run_spark.sh relies on it).
// The Spark SQL batch job (SalesBatchAnalytics) runs with scripts/run_batch.sh.
Compile / run / mainClass := Some("com.supermarket.SupermarketStreaming")
