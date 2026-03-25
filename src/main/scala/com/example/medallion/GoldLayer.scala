package com.example.medallion

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.DecimalType

/**
 * Gold Layer — star schema with SCD Type 2 dimensions, sourced from Data Vault.
 *
 * Reads Silver vault tables (hubs, links, satellites) and produces:
 *
 * Dimensions (SCD Type 2):
 *     - gold_dim_customer  — hub_customer ⋈ sat_customer with effective dates
 *     - gold_dim_product   — hub_product  ⋈ sat_product  with effective dates
 *     - gold_dim_date      — conformed calendar dimension
 *
 * Fact:
 *     - gold_fact_orders   — link_order ⋈ sat_order ⋈ dimension keys
 *
 * Marts (derived from star):
 *     - gold_revenue_by_category
 *     - gold_customer_ltv
 *     - gold_daily_sales
 */
object GoldLayer {

  private val Namespace = "rest.medallion"

  def main(args: Array[String]): Unit = {
    val spark = SparkSessionFactory.create("Medallion-Gold")

    buildDimCustomer(spark)
    buildDimProduct(spark)
    buildDimDate(spark)

    buildFactOrders(spark)

    buildRevenueByCategory(spark)
    buildCustomerLTV(spark)
    buildDailySales(spark)

    spark.stop()
  }

  // ── SCD Type 2 dimensions from vault ────────────────────────────

  /**
   * Customer dimension: hub ⋈ satellite history.
   * Each satellite row becomes an SCD2 version with effective_from / effective_to.
   */
  private def buildDimCustomer(spark: SparkSession): Unit = {
    val hub = spark.table(s"$Namespace.silver_hub_customer")
      .drop("load_ts", "record_source")
    val sat = spark.table(s"$Namespace.silver_sat_customer")

    val windowNext = Window.partitionBy("hk_customer").orderBy(col("load_ts").asc)

    val scd2 = hub
      .join(sat, Seq("hk_customer"), "inner")
      .withColumn("effective_from", col("load_ts"))
      .withColumn("effective_to",
        coalesce(
          lead(col("load_ts"), 1).over(windowNext),
          lit("9999-12-31 00:00:00").cast("timestamp")
        )
      )
      .withColumn("is_current",
        lead(col("load_ts"), 1).over(windowNext).isNull
      )
      .select(
        col("customer_id").cast("long").alias("customer_key"),
        col("customer_id"),
        col("name"),
        col("email"),
        col("country"),
        col("created_at"),
        col("is_active"),
        col("hash_diff").alias("attr_hash"),
        col("effective_from"),
        col("effective_to"),
        col("is_current"),
        current_timestamp().alias("_computed_at")
      )

    scd2.coalesce(1)
      .writeTo(s"$Namespace.gold_dim_customer")
      .using("iceberg")
      .partitionedBy(months(col("effective_from")))
      .createOrReplace()
  }

  /**
   * Product dimension: hub ⋈ satellite history.
   */
  private def buildDimProduct(spark: SparkSession): Unit = {
    val hub = spark.table(s"$Namespace.silver_hub_product")
      .drop("load_ts", "record_source")
    val sat = spark.table(s"$Namespace.silver_sat_product")

    val windowNext = Window.partitionBy("hk_product").orderBy(col("load_ts").asc)

    val scd2 = hub
      .join(sat, Seq("hk_product"), "inner")
      .withColumn("effective_from", col("load_ts"))
      .withColumn("effective_to",
        coalesce(
          lead(col("load_ts"), 1).over(windowNext),
          lit("9999-12-31 00:00:00").cast("timestamp")
        )
      )
      .withColumn("is_current",
        lead(col("load_ts"), 1).over(windowNext).isNull
      )
      .select(
        col("product_id").cast("long").alias("product_key"),
        col("product_id"),
        col("name").alias("product_name"),
        col("category"),
        col("unit_price"),
        col("hash_diff").alias("attr_hash"),
        col("effective_from"),
        col("effective_to"),
        col("is_current"),
        current_timestamp().alias("_computed_at")
      )

    scd2.coalesce(1)
      .writeTo(s"$Namespace.gold_dim_product")
      .using("iceberg")
      .partitionedBy(col("category"))
      .createOrReplace()
  }

  /** Calendar dimension from distinct order dates in the vault. */
  private def buildDimDate(spark: SparkSession): Unit = {
    val satOrder = spark.table(s"$Namespace.silver_sat_order")

    val dim = satOrder
      .select("order_date")
      .distinct()
      .withColumn("date_key", date_format(col("order_date"), "yyyyMMdd").cast("int"))
      .withColumn("full_date", col("order_date"))
      .withColumn("year", year(col("order_date")))
      .withColumn("quarter", quarter(col("order_date")))
      .withColumn("month", month(col("order_date")))
      .withColumn("month_name", date_format(col("order_date"), "MMMM"))
      .withColumn("day_of_month", dayofmonth(col("order_date")))
      .withColumn("day_of_week", dayofweek(col("order_date")))
      .withColumn("day_name", date_format(col("order_date"), "EEEE"))
      .withColumn("is_weekend", dayofweek(col("order_date")).isin(1, 7))
      .withColumn("_computed_at", current_timestamp())
      .select(
        "date_key", "full_date", "year", "quarter", "month", "month_name",
        "day_of_month", "day_of_week", "day_name", "is_weekend", "_computed_at"
      )

    dim.coalesce(1)
      .writeTo(s"$Namespace.gold_dim_date")
      .using("iceberg")
      .partitionedBy(months(col("full_date")))
      .createOrReplace()
  }

  // ── Fact table from vault ───────────────────────────────────────

  /**
   * Fact at order-line grain.
   * link_order (relationship) ⋈ latest sat_order (measures) ⋈ dimension keys.
   */
  private def buildFactOrders(spark: SparkSession): Unit = {
    val link = spark.table(s"$Namespace.silver_link_order")
    val hubOrder = spark.table(s"$Namespace.silver_hub_order")
      .select("hk_order", "order_id")
    val hubCust = spark.table(s"$Namespace.silver_hub_customer")
      .select(col("hk_customer"), col("customer_id").cast("long").alias("customer_key"))
    val hubProd = spark.table(s"$Namespace.silver_hub_product")
      .select(col("hk_product"), col("product_id").cast("long").alias("product_key"))

    val latestSatOrder = latestSatellite(
      spark.table(s"$Namespace.silver_sat_order"), "hk_order"
    )

    val fact = link
      .join(hubOrder, Seq("hk_order"), "inner")
      .join(latestSatOrder, Seq("hk_order"), "inner")
      .join(hubCust, Seq("hk_customer"), "inner")
      .join(hubProd, Seq("hk_product"), "inner")
      .select(
        col("order_id"),
        date_format(col("order_date"), "yyyyMMdd").cast("int").alias("date_key"),
        col("customer_key"),
        col("product_key"),
        col("order_date"),
        col("quantity"),
        col("total_price").cast(DecimalType(12, 2)).alias("total_price"),
        col("status").alias("order_status"),
        current_timestamp().alias("_computed_at")
      )

    fact.coalesce(1)
      .writeTo(s"$Namespace.gold_fact_orders")
      .using("iceberg")
      .partitionedBy(months(col("order_date")))
      .createOrReplace()
  }

  /** Get the latest satellite row per hash key (most recent load_ts). */
  private def latestSatellite(sat: DataFrame, hkCol: String): DataFrame = {
    val w = Window.partitionBy(hkCol).orderBy(col("load_ts").desc)
    sat
      .withColumn("_rn", row_number().over(w))
      .filter(col("_rn") === 1)
      .drop("_rn", "hash_diff", "load_ts", "record_source")
  }

  // ── Marts (from star) ───────────────────────────────────────────

  /** Revenue per product category from fact × current product dimension. */
  private def buildRevenueByCategory(spark: SparkSession): Unit = {
    val fact = spark.table(s"$Namespace.gold_fact_orders")
    val dimProduct = spark.table(s"$Namespace.gold_dim_product")
      .filter(col("is_current") === true)
      .select("product_key", "category")

    val result = fact
      .join(dimProduct, Seq("product_key"), "inner")
      .groupBy("category")
      .agg(
        sum("total_price").cast(DecimalType(12, 2)).alias("total_revenue"),
        count("order_id").alias("order_count"),
        avg("total_price").cast(DecimalType(10, 2)).alias("avg_order_value"),
        countDistinct("customer_key").alias("unique_customers")
      )
      .withColumn("_computed_at", current_timestamp())
      .orderBy(col("total_revenue").desc)

    result.coalesce(1)
      .writeTo(s"$Namespace.gold_revenue_by_category")
      .using("iceberg")
      .partitionedBy(col("category"))
      .createOrReplace()
  }

  /** Customer lifetime value from fact × current customer dimension. */
  private def buildCustomerLTV(spark: SparkSession): Unit = {
    val fact = spark.table(s"$Namespace.gold_fact_orders")
    val dimCustomer = spark.table(s"$Namespace.gold_dim_customer")
      .filter(col("is_current") === true)
      .select("customer_key", "customer_id", "name", "email", "country")

    val orderStats = fact
      .groupBy("customer_key")
      .agg(
        sum("total_price").cast(DecimalType(12, 2)).alias("total_spend"),
        count("order_id").alias("order_count"),
        min("order_date").alias("first_order_date"),
        max("order_date").alias("last_order_date"),
        avg("total_price").cast(DecimalType(10, 2)).alias("avg_order_value")
      )

    val result = orderStats
      .join(dimCustomer, Seq("customer_key"), "inner")
      .withColumn("_computed_at", current_timestamp())
      .orderBy(col("total_spend").desc)

    result.coalesce(1)
      .writeTo(s"$Namespace.gold_customer_ltv")
      .using("iceberg")
      .createOrReplace()
  }

  /** Daily sales from fact × date dimension. */
  private def buildDailySales(spark: SparkSession): Unit = {
    val fact = spark.table(s"$Namespace.gold_fact_orders")
    val dimDate = spark.table(s"$Namespace.gold_dim_date")
      .select("date_key", "full_date")

    val result = fact
      .join(dimDate, Seq("date_key"), "inner")
      .groupBy("full_date")
      .agg(
        sum("total_price").cast(DecimalType(12, 2)).alias("daily_revenue"),
        count("order_id").alias("order_count"),
        sum("quantity").alias("items_sold"),
        countDistinct("customer_key").alias("unique_customers")
      )
      .withColumnRenamed("full_date", "order_date")
      .withColumn("_computed_at", current_timestamp())
      .orderBy("order_date")

    result.coalesce(1)
      .writeTo(s"$Namespace.gold_daily_sales")
      .using("iceberg")
      .partitionedBy(months(col("order_date")))
      .createOrReplace()
  }
}
