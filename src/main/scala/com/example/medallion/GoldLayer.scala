package com.example.medallion

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.DecimalType

/**
 * Gold Layer — business-level aggregations.
 *
 * Reads from Silver tables and produces three analytics-ready datasets:
 *   - Revenue by product category
 *   - Customer lifetime value (LTV)
 *   - Daily sales summary
 *
 * Partitioning strategy:
 *   - gold_daily_sales         → months(order_date) — time-series queries
 *   - gold_revenue_by_category → category (identity) — BI drill-down by category
 *   - gold_customer_ltv        → none (small result set, full-scan is fine)
 */
object GoldLayer {

  private val Namespace = "rest.medallion"

  def main(args: Array[String]): Unit = {
    val spark = SparkSessionFactory.create("Medallion-Gold")

    buildRevenueByCategory(spark)
    buildCustomerLTV(spark)
    buildDailySales(spark)

    spark.stop()
  }

  /**
   * Total revenue, order count, and avg order value per product category.
   */
  private def buildRevenueByCategory(spark: SparkSession): Unit = {
    val orders = spark.table(s"$Namespace.silver_orders")
    val products = spark.table(s"$Namespace.silver_products_scd2")
      .filter(col("is_current") === true)
      .select("product_id", "category")

    val result = orders
      .join(products, Seq("product_id"), "inner")
      .groupBy("category")
      .agg(
        sum("total_price").cast(DecimalType(12, 2)).alias("total_revenue"),
        count("order_id").alias("order_count"),
        avg("total_price").cast(DecimalType(10, 2)).alias("avg_order_value"),
        countDistinct("customer_id").alias("unique_customers")
      )
      .withColumn("_computed_at", current_timestamp())
      .orderBy(col("total_revenue").desc)

    result.coalesce(1)
      .writeTo(s"$Namespace.gold_revenue_by_category")
      .using("iceberg")
      .partitionedBy(col("category"))
      .createOrReplace()
  }

  /**
   * Customer lifetime value: total spend, order count, first/last order dates.
   */
  private def buildCustomerLTV(spark: SparkSession): Unit = {
    val orders = spark.table(s"$Namespace.silver_orders")
    val customers = spark.table(s"$Namespace.silver_customers_scd2")
      .filter(col("is_current") === true)
      .select("customer_id", "name", "email", "country")

    val orderStats = orders
      .groupBy("customer_id")
      .agg(
        sum("total_price").cast(DecimalType(12, 2)).alias("total_spend"),
        count("order_id").alias("order_count"),
        min("order_date").alias("first_order_date"),
        max("order_date").alias("last_order_date"),
        avg("total_price").cast(DecimalType(10, 2)).alias("avg_order_value")
      )

    val result = orderStats
      .join(customers, Seq("customer_id"), "inner")
      .withColumn("_computed_at", current_timestamp())
      .orderBy(col("total_spend").desc)

    result.coalesce(1)
      .writeTo(s"$Namespace.gold_customer_ltv")
      .using("iceberg")
      .createOrReplace()
  }

  /**
   * Daily sales summary: revenue, orders, items sold, and unique customers per day.
   */
  private def buildDailySales(spark: SparkSession): Unit = {
    val orders = spark.table(s"$Namespace.silver_orders")

    val result = orders
      .groupBy("order_date")
      .agg(
        sum("total_price").cast(DecimalType(12, 2)).alias("daily_revenue"),
        count("order_id").alias("order_count"),
        sum("quantity").alias("items_sold"),
        countDistinct("customer_id").alias("unique_customers")
      )
      .withColumn("_computed_at", current_timestamp())
      .orderBy("order_date")

    result.coalesce(1)
      .writeTo(s"$Namespace.gold_daily_sales")
      .using("iceberg")
      .partitionedBy(months(col("order_date")))
      .createOrReplace()
  }
}
