package com.example.medallion

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/**
 * Silver Layer — Data Vault 2.0.
 *
 * Reads cleansed Bronze data and models it as:
 *
 *   Hubs  (business keys, insert-only):
 *     - hub_customer  (hk_customer, customer_id, load_ts, record_source)
 *     - hub_product   (hk_product,  product_id,  load_ts, record_source)
 *     - hub_order     (hk_order,    order_id,    load_ts, record_source)
 *
 *   Links (relationships, insert-only):
 *     - link_order    (hk_link_order, hk_order, hk_customer, hk_product, load_ts, record_source)
 *
 *   Satellites (descriptive attributes, insert-only, hash-diff for change detection):
 *     - sat_customer  (hk_customer, name, email, country, created_at, is_active, hash_diff, load_ts)
 *     - sat_product   (hk_product,  name, category, unit_price, hash_diff, load_ts)
 *     - sat_order     (hk_order,    order_date, quantity, total_price, status, hash_diff, load_ts)
 *
 *   Hash keys use SHA-256 of the natural business key.
 *   Satellites only insert a new row when hash_diff changes (delta detection).
 */
object SilverLayer {

  private val Namespace = "rest.medallion"
  private val RecordSource = "bronze"

  def main(args: Array[String]): Unit = {
    val spark = SparkSessionFactory.create("Medallion-Silver")

    val customers = cleanBronzeCustomers(spark)
    val products  = cleanBronzeProducts(spark)
    val orders    = cleanBronzeOrders(spark)

    loadHubCustomer(spark, customers)
    loadHubProduct(spark, products)
    loadHubOrder(spark, orders)

    loadLinkOrder(spark, orders)

    loadSatCustomer(spark, customers)
    loadSatProduct(spark, products)
    loadSatOrder(spark, orders)

    spark.stop()
  }

  // ── Bronze cleansing (pre-vault) ─────────────────────────────────

  private def cleanBronzeCustomers(spark: SparkSession): DataFrame = {
    spark.table(s"$Namespace.bronze_customers")
      .filter(col("customer_id").isNotNull && col("name").isNotNull)
      .filter(col("email") =!= "" && col("email").isNotNull)
      .dropDuplicates("customer_id")
  }

  private def cleanBronzeProducts(spark: SparkSession): DataFrame = {
    spark.table(s"$Namespace.bronze_products")
      .filter(col("product_id").isNotNull && col("unit_price") > 0)
      .withColumn("unit_price", col("unit_price").cast(DecimalType(10, 2)))
      .dropDuplicates("product_id")
  }

  private def cleanBronzeOrders(spark: SparkSession): DataFrame = {
    val windowSpec = Window.partitionBy("order_id").orderBy(col("order_date").desc)

    spark.table(s"$Namespace.bronze_orders")
      .filter(col("order_id").isNotNull && col("status") =!= "cancelled")
      .withColumn("total_price", col("total_price").cast(DecimalType(10, 2)))
      .withColumn("_row_num", row_number().over(windowSpec))
      .filter(col("_row_num") === 1)
      .drop("_row_num")
  }

  // ── Hubs ─────────────────────────────────────────────────────────

  private def loadHubCustomer(spark: SparkSession, df: DataFrame): Unit = {
    val hub = df
      .select(
        sha2(col("customer_id").cast("string"), 256).alias("hk_customer"),
        col("customer_id"),
        current_timestamp().alias("load_ts"),
        lit(RecordSource).alias("record_source")
      )
      .dropDuplicates("hk_customer")

    mergeHub(spark, hub, s"$Namespace.silver_hub_customer", "hk_customer")
  }

  private def loadHubProduct(spark: SparkSession, df: DataFrame): Unit = {
    val hub = df
      .select(
        sha2(col("product_id").cast("string"), 256).alias("hk_product"),
        col("product_id"),
        current_timestamp().alias("load_ts"),
        lit(RecordSource).alias("record_source")
      )
      .dropDuplicates("hk_product")

    mergeHub(spark, hub, s"$Namespace.silver_hub_product", "hk_product")
  }

  private def loadHubOrder(spark: SparkSession, df: DataFrame): Unit = {
    val hub = df
      .select(
        sha2(col("order_id").cast("string"), 256).alias("hk_order"),
        col("order_id"),
        current_timestamp().alias("load_ts"),
        lit(RecordSource).alias("record_source")
      )
      .dropDuplicates("hk_order")

    mergeHub(spark, hub, s"$Namespace.silver_hub_order", "hk_order")
  }

  /** Insert-only merge for hubs: only add business keys not yet present. */
  private def mergeHub(spark: SparkSession, incoming: DataFrame, table: String, hkCol: String): Unit = {
    if (!spark.catalog.tableExists(table)) {
      incoming.coalesce(1)
        .writeTo(table)
        .using("iceberg")
        .createOrReplace()
    } else {
      val existing = spark.table(table).select(hkCol)
      val newRows = incoming.join(existing, Seq(hkCol), "left_anti")
      if (!newRows.isEmpty) {
        newRows.coalesce(1).writeTo(table).append()
      }
    }
  }

  // ── Links ────────────────────────────────────────────────────────

  private def loadLinkOrder(spark: SparkSession, orders: DataFrame): Unit = {
    val link = orders
      .select(
        sha2(
          concat_ws("||",
            col("order_id").cast("string"),
            col("customer_id").cast("string"),
            col("product_id").cast("string")
          ), 256
        ).alias("hk_link_order"),
        sha2(col("order_id").cast("string"), 256).alias("hk_order"),
        sha2(col("customer_id").cast("string"), 256).alias("hk_customer"),
        sha2(col("product_id").cast("string"), 256).alias("hk_product"),
        current_timestamp().alias("load_ts"),
        lit(RecordSource).alias("record_source")
      )
      .dropDuplicates("hk_link_order")

    mergeHub(spark, link, s"$Namespace.silver_link_order", "hk_link_order")
  }

  // ── Satellites ───────────────────────────────────────────────────

  private def loadSatCustomer(spark: SparkSession, df: DataFrame): Unit = {
    val sat = df
      .select(
        sha2(col("customer_id").cast("string"), 256).alias("hk_customer"),
        col("name"),
        col("email"),
        col("country"),
        col("created_at"),
        col("is_active"),
        sha2(
          concat_ws("||",
            coalesce(col("name"), lit("")),
            coalesce(col("email"), lit("")),
            coalesce(col("country"), lit("")),
            coalesce(col("is_active").cast("string"), lit(""))
          ), 256
        ).alias("hash_diff"),
        current_timestamp().alias("load_ts"),
        lit(RecordSource).alias("record_source")
      )

    mergeSatellite(spark, sat, s"$Namespace.silver_sat_customer", "hk_customer")
  }

  private def loadSatProduct(spark: SparkSession, df: DataFrame): Unit = {
    val sat = df
      .select(
        sha2(col("product_id").cast("string"), 256).alias("hk_product"),
        col("name"),
        col("category"),
        col("unit_price"),
        sha2(
          concat_ws("||",
            coalesce(col("name"), lit("")),
            coalesce(col("category"), lit("")),
            coalesce(col("unit_price").cast("string"), lit(""))
          ), 256
        ).alias("hash_diff"),
        current_timestamp().alias("load_ts"),
        lit(RecordSource).alias("record_source")
      )

    mergeSatellite(spark, sat, s"$Namespace.silver_sat_product", "hk_product")
  }

  private def loadSatOrder(spark: SparkSession, df: DataFrame): Unit = {
    val sat = df
      .select(
        sha2(col("order_id").cast("string"), 256).alias("hk_order"),
        col("order_date"),
        col("quantity"),
        col("total_price"),
        col("status"),
        sha2(
          concat_ws("||",
            coalesce(col("order_date").cast("string"), lit("")),
            coalesce(col("quantity").cast("string"), lit("")),
            coalesce(col("total_price").cast("string"), lit("")),
            coalesce(col("status"), lit(""))
          ), 256
        ).alias("hash_diff"),
        current_timestamp().alias("load_ts"),
        lit(RecordSource).alias("record_source")
      )

    mergeSatellite(spark, sat, s"$Namespace.silver_sat_order", "hk_order")
  }

  /**
   * Insert-only merge for satellites: only insert rows whose hash_diff
   * differs from the latest existing row for that hash key.
   */
  private def mergeSatellite(spark: SparkSession, incoming: DataFrame, table: String, hkCol: String): Unit = {
    if (!spark.catalog.tableExists(table)) {
      incoming.coalesce(1)
        .writeTo(table)
        .using("iceberg")
        .createOrReplace()
    } else {
      val windowLatest = Window.partitionBy(hkCol).orderBy(col("load_ts").desc)

      val latestExisting = spark.table(table)
        .withColumn("_rn", row_number().over(windowLatest))
        .filter(col("_rn") === 1)
        .drop("_rn")
        .select(col(hkCol), col("hash_diff").alias("existing_hash_diff"))

      val changed = incoming.alias("s")
        .join(latestExisting.alias("e"), Seq(hkCol), "left")
        .filter(col("existing_hash_diff").isNull || col("s.hash_diff") =!= col("existing_hash_diff"))
        .select("s.*")

      if (!changed.isEmpty) {
        changed.coalesce(1).writeTo(table).append()
      }
    }
  }
}
