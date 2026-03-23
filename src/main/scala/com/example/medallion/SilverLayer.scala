package com.example.medallion

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/**
 * Silver Layer — cleansed and enriched data.
 *
 * Reads from Bronze tables and applies:
 *   - Type casting & date parsing
 *   - Null / invalid record filtering
 *   - Deduplication (orders by order_id keeping latest)
 *   - Referential integrity check (drop orphan orders)
 *   - Enrichment via joins (orders + customers + products)
 *
 * Partitioning strategy (inherits time axis from Bronze):
 *   - silver_orders    → days(order_date)  — finer grain for targeted queries
 *   - silver_customers → months(created_at)
 *   - silver_products  → none (small dimension)
 */
object SilverLayer {

  private val Namespace = "rest.medallion"

  def main(args: Array[String]): Unit = {
    val spark = SparkSessionFactory.create("Medallion-Silver")

    cleanCustomers(spark)
    cleanProducts(spark)
    cleanOrders(spark)

    spark.stop()
  }

  private def cleanCustomers(spark: SparkSession): Unit = {
    val bronze = spark.table(s"$Namespace.bronze_customers")

    val silver = bronze
      .filter(col("customer_id").isNotNull && col("name").isNotNull)
      .filter(col("email") =!= "" && col("email").isNotNull)
      .withColumn("_loaded_at", current_timestamp())
      .dropDuplicates("customer_id")

    silver.coalesce(1)
      .writeTo(s"$Namespace.silver_customers")
      .using("iceberg")
      .partitionedBy(months(col("created_at")))
      .createOrReplace()
  }

  private def cleanProducts(spark: SparkSession): Unit = {
    val bronze = spark.table(s"$Namespace.bronze_products")

    val silver = bronze
      .filter(col("product_id").isNotNull && col("unit_price") > 0)
      .withColumn("unit_price", col("unit_price").cast(DecimalType(10, 2)))
      .withColumn("_loaded_at", current_timestamp())
      .dropDuplicates("product_id")

    silver.coalesce(1)
      .writeTo(s"$Namespace.silver_products")
      .using("iceberg")
      .createOrReplace()
  }

  private def cleanOrders(spark: SparkSession): Unit = {
    val bronzeOrders = spark.table(s"$Namespace.bronze_orders")
    val silverCustomers = spark.table(s"$Namespace.silver_customers")
    val silverProducts = spark.table(s"$Namespace.silver_products")

    val windowSpec = Window.partitionBy("order_id").orderBy(col("order_date").desc)

    val deduped = bronzeOrders
      .filter(col("order_id").isNotNull && col("status") =!= "cancelled")
      .withColumn("_row_num", row_number().over(windowSpec))
      .filter(col("_row_num") === 1)
      .drop("_row_num")

    val validOrders = deduped
      .join(silverCustomers.select("customer_id"), Seq("customer_id"), "inner")
      .join(silverProducts.select("product_id"), Seq("product_id"), "inner")

    val silver = validOrders
      .withColumn("total_price", col("total_price").cast(DecimalType(10, 2)))
      .withColumn("_loaded_at", current_timestamp())

    silver.coalesce(1)
      .writeTo(s"$Namespace.silver_orders")
      .using("iceberg")
      .partitionedBy(days(col("order_date")))
      .createOrReplace()
  }
}
