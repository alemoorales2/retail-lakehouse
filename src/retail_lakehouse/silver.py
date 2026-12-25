"""Silver: typed, deduplicated and validated data, without direct personal identifiers."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from . import privacy, quality, scd2

TABLES = {
    "products": """product_key BIGINT NOT NULL, product_id STRING NOT NULL, name STRING, category STRING,
        supplier STRING, list_price DECIMAL(10,2), valid_from TIMESTAMP NOT NULL, valid_to TIMESTAMP,
        is_current BOOLEAN NOT NULL""",
    "customers": """customer_id STRING NOT NULL, email_code STRING, age_band STRING, province_code STRING,
        updated_at TIMESTAMP""",
    "stores": "store_id STRING NOT NULL, name STRING, city STRING, region STRING",
    "sales_lines": """ticket_id STRING NOT NULL, line_id INT NOT NULL, store_id STRING, customer_id STRING,
        product_id STRING NOT NULL, sold_at TIMESTAMP NOT NULL, type STRING, quantity INT,
        amount DECIMAL(10,2), _source_file STRING, _ingested_at TIMESTAMP""",
    "quarantine": """record_id STRING NOT NULL, source STRING, failed_rules ARRAY<STRING>, record STRING,
        _source_file STRING, _ingested_at TIMESTAMP""",
    "quality_log": """batch_id BIGINT NOT NULL, run_id STRING, checked_at TIMESTAMP, lines_read BIGINT,
        rejected BIGINT, duplicated BIGINT""",
}


def refresh(spark, checkpoints, run_id, key):
    for table, columns in TABLES.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS silver.{table} ({columns}) USING delta")
    refresh_products(spark)
    refresh_customers(spark, key)
    refresh_stores(spark)
    refresh_sales(spark, checkpoints, run_id)


def refresh_products(spark):
    raw = spark.table("bronze.products")
    typed = raw.select(
        "product_id", "name", "category", "supplier",
        F.expr("try_cast(list_price AS DECIMAL(10,2))").alias("list_price"),
        F.expr("try_cast(changed_at AS TIMESTAMP)").alias("changed_at"),
        _record(raw), "_source_file", "_ingested_at")
    checked = quality.check(typed, "products")
    quality.quarantine(checked, "products")
    scd2.merge_versions(spark, scd2.build_versions(quality.passed(checked)))


def refresh_customers(spark, key):
    """SCD type 1: only the latest values, because old personal data should not be kept."""
    masked = privacy.pseudonymise(spark.table("bronze.customers"), key)
    masked = masked.withColumn("record", _record(masked))       # quarantine never sees the raw row
    checked = quality.check(masked, "customers")
    quality.quarantine(checked, "customers")
    latest = Window.partitionBy("customer_id").orderBy(F.desc("updated_at"), F.desc("_ingested_at"))
    (quality.passed(checked)
     .withColumn("_n", F.row_number().over(latest)).where("_n = 1")
     .select("customer_id", "email_code", "age_band", "province_code", "updated_at")
     .createOrReplaceTempView("latest_customers"))
    spark.sql("""
        MERGE INTO silver.customers t USING latest_customers s ON t.customer_id = s.customer_id
        WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")


def refresh_stores(spark):
    spark.sql("""
        MERGE INTO silver.stores t
        USING (SELECT store_id, max_by(struct(name, city, region), _ingested_at) AS s
               FROM bronze.stores WHERE store_id IS NOT NULL GROUP BY store_id) n
        ON t.store_id = n.store_id
        WHEN MATCHED THEN UPDATE SET name = n.s.name, city = n.s.city, region = n.s.region
        WHEN NOT MATCHED THEN INSERT (store_id, name, city, region)
            VALUES (n.store_id, n.s.name, n.s.city, n.s.region)""")


def refresh_sales(spark, checkpoints, run_id):
    """Read only the new bronze tickets. MERGE makes the load idempotent if a batch is repeated."""
    catalog = spark.catalog.currentCatalog()

    def load(batch, batch_id):
        batch.sparkSession.catalog.setCurrentCatalog(catalog)       # a batch may run in its own session
        load_sales(batch, batch_id, run_id)

    (spark.readStream.table("bronze.tickets")
     .writeStream.foreachBatch(load)
     .option("checkpointLocation", f"{checkpoints}/silver_sales")
     .trigger(availableNow=True).start().awaitTermination())


def load_sales(batch, batch_id, run_id):
    spark = batch.sparkSession
    known = spark.table("silver.products").select("product_id").distinct().withColumn("_known_product", F.lit(True))
    lines = ticket_lines(batch).join(F.broadcast(known), "product_id", "left")
    checked = quality.check(lines, "tickets")
    quality.quarantine(checked, "tickets")

    copies = Window.partitionBy("ticket_id", "line_id").orderBy("_ingested_at", "_source_file")
    numbered = quality.passed(checked).withColumn("_copy", F.row_number().over(copies))
    numbered.where("_copy = 1").createOrReplaceTempView("new_lines")
    inserted = spark.sql("""
        MERGE INTO silver.sales_lines t USING new_lines s
        ON t.ticket_id = s.ticket_id AND t.line_id = s.line_id
        WHEN NOT MATCHED THEN INSERT (ticket_id, line_id, store_id, customer_id, product_id, sold_at,
                                      type, quantity, amount, _source_file, _ingested_at)
            VALUES (s.ticket_id, s.line_id, s.store_id, s.customer_id, s.product_id, s.sold_at,
                    s.type, s.quantity, s.amount, s._source_file, s._ingested_at)
        """).first().num_inserted_rows

    (checked.agg(F.count("*").alias("lines_read"), F.count_if(F.size("failed_rules") > 0).alias("rejected"))
     .select(F.lit(batch_id).alias("batch_id"), F.lit(run_id).alias("run_id"),
             F.current_timestamp().alias("checked_at"), "lines_read", "rejected",
             (F.col("lines_read") - F.col("rejected") - F.lit(inserted)).alias("duplicated"))
     .createOrReplaceTempView("batch_quality"))
    spark.sql("""
        MERGE INTO silver.quality_log t USING batch_quality s ON t.batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT *""")


def ticket_lines(tickets):
    """One typed row per ticket line. An unreadable ticket stays as a single row, to be rejected."""
    readable = F.col("_corrupt_record").isNull()
    return (
        tickets
        .select("*", F.explode_outer(F.when(readable, F.col("lines"))).alias("line"))
        .select(
            "ticket_id", "store_id", "customer_id", "type", "_corrupt_record",
            F.expr("try_cast(sold_at AS TIMESTAMP)").alias("sold_at"),
            F.expr("try_cast(line.line_id AS INT)").alias("line_id"),
            F.col("line.product_id").alias("product_id"),
            F.expr("try_cast(line.quantity AS INT)").alias("quantity"),
            F.expr("try_cast(line.amount AS DECIMAL(10,2))").alias("amount"),
            F.to_json(F.struct("ticket_id", "store_id", "customer_id", "sold_at", "type", "line",
                               "_corrupt_record")).alias("record"),
            "_source_file", "_ingested_at")
    )


def _record(df):
    """The row as JSON, without the audit columns."""
    return F.to_json(F.struct(*[c for c in df.columns if c not in ("_source_file", "_ingested_at")])).alias("record")
