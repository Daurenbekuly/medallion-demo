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
 *   - silver_*_scd2    → months(effective_from)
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

    val snapshot = bronze
      .filter(col("customer_id").isNotNull && col("name").isNotNull)
      .filter(col("email") =!= "" && col("email").isNotNull)
      .withColumn("_loaded_at", current_timestamp())
      .dropDuplicates("customer_id")

    // Keep the current snapshot table for fact joins.
    snapshot.coalesce(1)
      .writeTo(s"$Namespace.silver_customers")
      .using("iceberg")
      .partitionedBy(months(col("created_at")))
      .createOrReplace()

    // SCD Type 2 table keeps full customer history.
    val scd2Table = s"$Namespace.silver_customers_scd2"
    val exists = spark.catalog.tableExists(scd2Table)
    val runTs = current_timestamp()
    val maxDate = lit("9999-12-31").cast("date")

    val source = snapshot
      .select(
        col("customer_id"),
        col("name"),
        col("email"),
        col("country"),
        col("created_at"),
        col("is_active"),
        sha2(
          concat_ws(
            "||",
            coalesce(col("name"), lit("")),
            coalesce(col("email"), lit("")),
            coalesce(col("country"), lit("")),
            coalesce(col("is_active").cast("string"), lit(""))
          ),
          256
        ).alias("attr_hash")
      )

    val scd2Result =
      if (!exists) {
        source
          .withColumn("effective_from", runTs)
          .withColumn("effective_to", maxDate)
          .withColumn("is_current", lit(true))
      } else {
        val existing = spark.table(scd2Table)
        val current = existing.filter(col("is_current") === true)
        val history = existing.filter(col("is_current") === false)

        val unchangedCurrent = current.alias("c")
          .join(source.alias("s"), Seq("customer_id"), "inner")
          .filter(col("c.attr_hash") === col("s.attr_hash"))
          .select("c.*")

        val changedCurrentExpired = current.alias("c")
          .join(source.alias("s"), Seq("customer_id"), "inner")
          .filter(col("c.attr_hash") =!= col("s.attr_hash"))
          .select(col("c.*"))
          .withColumn("effective_to", current_timestamp())
          .withColumn("is_current", lit(false))

        val changedOrNewCurrent = source.alias("s")
          .join(current.alias("c"), Seq("customer_id"), "left")
          .filter(col("c.customer_id").isNull || col("c.attr_hash") =!= col("s.attr_hash"))
          .select(col("s.*"))
          .withColumn("effective_from", runTs)
          .withColumn("effective_to", maxDate)
          .withColumn("is_current", lit(true))

        history
          .unionByName(unchangedCurrent)
          .unionByName(changedCurrentExpired)
          .unionByName(changedOrNewCurrent)
      }

    scd2Result.coalesce(1)
      .writeTo(scd2Table)
      .using("iceberg")
      .partitionedBy(months(col("effective_from")))
      .createOrReplace()
  }

  private def cleanProducts(spark: SparkSession): Unit = {
    val bronze = spark.table(s"$Namespace.bronze_products")

    val snapshot = bronze
      .filter(col("product_id").isNotNull && col("unit_price") > 0)
      .withColumn("unit_price", col("unit_price").cast(DecimalType(10, 2)))
      .withColumn("_loaded_at", current_timestamp())
      .dropDuplicates("product_id")

    // Keep the current snapshot table for fact joins and convenience.
    snapshot.coalesce(1)
      .writeTo(s"$Namespace.silver_products")
      .using("iceberg")
      .createOrReplace()

    // SCD Type 2 table keeps full product history.
    val scd2Table = s"$Namespace.silver_products_scd2"
    val exists = spark.catalog.tableExists(scd2Table)
    val runTs = current_timestamp()
    val maxDate = lit("9999-12-31").cast("date")

    val source = snapshot
      .select(
        col("product_id"),
        col("name"),
        col("category"),
        col("unit_price"),
        sha2(
          concat_ws(
            "||",
            coalesce(col("name"), lit("")),
            coalesce(col("category"), lit("")),
            coalesce(col("unit_price").cast("string"), lit(""))
          ),
          256
        ).alias("attr_hash")
      )

    val scd2Result =
      if (!exists) {
        source
          .withColumn("effective_from", runTs)
          .withColumn("effective_to", maxDate)
          .withColumn("is_current", lit(true))
      } else {
        val existing = spark.table(scd2Table)
        val current = existing.filter(col("is_current") === true)
        val history = existing.filter(col("is_current") === false)

        val unchangedCurrent = current.alias("c")
          .join(source.alias("s"), Seq("product_id"), "inner")
          .filter(col("c.attr_hash") === col("s.attr_hash"))
          .select("c.*")

        val changedCurrentExpired = current.alias("c")
          .join(source.alias("s"), Seq("product_id"), "inner")
          .filter(col("c.attr_hash") =!= col("s.attr_hash"))
          .select(col("c.*"))
          .withColumn("effective_to", current_timestamp())
          .withColumn("is_current", lit(false))

        val changedOrNewCurrent = source.alias("s")
          .join(current.alias("c"), Seq("product_id"), "left")
          .filter(col("c.product_id").isNull || col("c.attr_hash") =!= col("s.attr_hash"))
          .select(col("s.*"))
          .withColumn("effective_from", runTs)
          .withColumn("effective_to", maxDate)
          .withColumn("is_current", lit(true))

        history
          .unionByName(unchangedCurrent)
          .unionByName(changedCurrentExpired)
          .unionByName(changedOrNewCurrent)
      }

    scd2Result.coalesce(1)
      .writeTo(scd2Table)
      .using("iceberg")
      .partitionedBy(months(col("effective_from")))
      .createOrReplace()
  }

  private def cleanOrders(spark: SparkSession): Unit = {
    val bronzeOrders = spark.table(s"$Namespace.bronze_orders")
    val currentCustomers = spark.table(s"$Namespace.silver_customers_scd2")
      .filter(col("is_current") === true)
      .select("customer_id")
    val currentProducts = spark.table(s"$Namespace.silver_products_scd2")
      .filter(col("is_current") === true)
      .select("product_id")

    val windowSpec = Window.partitionBy("order_id").orderBy(col("order_date").desc)

    val deduped = bronzeOrders
      .filter(col("order_id").isNotNull && col("status") =!= "cancelled")
      .withColumn("_row_num", row_number().over(windowSpec))
      .filter(col("_row_num") === 1)
      .drop("_row_num")

    val validOrders = deduped
      .join(currentCustomers, Seq("customer_id"), "inner")
      .join(currentProducts, Seq("product_id"), "inner")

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
