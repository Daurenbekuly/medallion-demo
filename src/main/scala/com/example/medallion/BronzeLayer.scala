package com.example.medallion

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * Bronze Layer — raw data ingestion.
 *
 * Simulates landing raw e-commerce data (orders, customers, products)
 * and persisting it as-is into Iceberg tables without transformation.
 * In production this would read from Kafka, S3 raw files, JDBC, etc.
 *
 * Partitioning strategy:
 *   - orders   → months(order_date)  — query pattern is time-range scans
 *   - customers → months(created_at) — supports incremental onboarding analysis
 *   - products  → none (small dimension, no date axis)
 */
object BronzeLayer {

  private val Namespace = "rest.medallion"

  def main(args: Array[String]): Unit = {
    val spark = SparkSessionFactory.create("Medallion-Bronze")

    spark.sql(s"CREATE NAMESPACE IF NOT EXISTS $Namespace")

    ingestCustomers(spark)
    ingestProducts(spark)
    ingestOrders(spark)

    spark.stop()
  }

  private def ingestCustomers(spark: SparkSession): Unit = {
    import spark.implicits._

    val raw = Seq(
      (1, "Alibi",     "alibi@example.com",     "KZ", "2024-01-15", true),
      (2, "Serzhan",   "serzhan@example.com",   "KZ", "2024-02-20", true),
      (3, "Aizharkyn", "aizharkyn@example.com", "KZ", "2024-03-10", true),
      (4, "Alice",     "alice@example.com",     "US", "2024-04-05", true),
      (5, "Bob",       "bob@example.com",       "US", "2024-05-12", true),
      (6, "Charlie",   "charlie@example.com",   "GB", "2024-06-01", true),
      (7, "Diana",     "diana@example.com",     "DE", "2024-07-18", false),
      (8, "Eve",       "",                       "FR", "2024-08-22", true),
      (9, "Frank",     "frank@example.com",     "US", "2024-09-30", true),
      (10, null,       "unknown@example.com",   "XX", "2024-10-01", true)
    ).toDF("customer_id", "name", "email", "country", "created_at", "is_active")
      .withColumn("created_at", to_date(col("created_at"), "yyyy-MM-dd"))

    raw.coalesce(1)
      .writeTo(s"$Namespace.bronze_customers")
      .using("iceberg")
      .partitionedBy(months(col("created_at")))
      .createOrReplace()
  }

  private def ingestProducts(spark: SparkSession): Unit = {
    import spark.implicits._

    val raw = Seq(
      (101, "Laptop",       "Electronics", 999.99),
      (102, "Headphones",   "Electronics", 149.99),
      (103, "Kotlin Book",  "Books",       39.99),
      (104, "Scala Book",   "Books",       44.99),
      (105, "Sneakers",     "Clothing",    89.99),
      (106, "T-Shirt",      "Clothing",    24.99),
      (107, "Coffee Maker", "Home",        79.99),
      (108, "Desk Lamp",    "Home",        34.99),
      (109, "Monitor",      "Electronics", 449.99),
      (110, "Backpack",     "Clothing",    59.99)
    ).toDF("product_id", "name", "category", "unit_price")

    raw.coalesce(1)
      .writeTo(s"$Namespace.bronze_products")
      .using("iceberg")
      .createOrReplace()
  }

  private def ingestOrders(spark: SparkSession): Unit = {
    import spark.implicits._

    val raw = Seq(
      (1001, 1, 101, 1, 999.99,  "2025-01-10", "completed"),
      (1002, 1, 103, 2,  79.98,  "2025-01-12", "completed"),
      (1003, 2, 102, 1, 149.99,  "2025-01-15", "completed"),
      (1004, 3, 105, 2, 179.98,  "2025-02-01", "completed"),
      (1005, 4, 101, 1, 999.99,  "2025-02-10", "completed"),
      (1006, 4, 106, 3,  74.97,  "2025-02-10", "completed"),
      (1007, 5, 107, 1,  79.99,  "2025-02-20", "completed"),
      (1008, 6, 109, 2, 899.98,  "2025-03-01", "completed"),
      (1009, 1, 104, 1,  44.99,  "2025-03-05", "completed"),
      (1010, 2, 110, 1,  59.99,  "2025-03-10", "shipped"),
      (1011, 7, 108, 1,  34.99,  "2025-03-12", "cancelled"),
      (1012, 9, 101, 1, 999.99,  "2025-03-15", "completed"),
      (1013, 5, 102, 2, 299.98,  "2025-03-18", "completed"),
      (1014, 3, 103, 1,  39.99,  "2025-03-20", "pending"),
      (1015, 1, 101, 1, 999.99,  "2025-01-10", "completed"), // duplicate of 1001
      (1016, 10, 106, 1,  24.99, "2025-03-22", "completed"), // customer with null name
      (1017, 99, 101, 1, 999.99, "2025-03-22", "completed")  // orphan — customer 99 doesn't exist
    ).toDF("order_id", "customer_id", "product_id", "quantity", "total_price", "order_date", "status")
      .withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd"))

    raw.coalesce(1)
      .writeTo(s"$Namespace.bronze_orders")
      .using("iceberg")
      .partitionedBy(months(col("order_date")))
      .createOrReplace()
  }
}
