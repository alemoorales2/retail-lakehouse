"""Price history as a slowly changing dimension of type 2."""
from pyspark.sql import Window
from pyspark.sql import functions as F

TRACKED = ["name", "category", "supplier", "list_price"]


def build_versions(changes):
    """Turn a change log into versions valid in ``[valid_from, valid_to)``.

    The usual "close the current row, open a new one" breaks when a change arrives late. Here the
    order comes from the date of the change, never from the order of arrival, so a late change
    simply takes its place between two versions.
    """
    same_change = Window.partitionBy("product_id", "changed_at").orderBy(F.desc("_ingested_at"), F.desc("_source_file"))
    timeline = Window.partitionBy("product_id").orderBy("changed_at")
    state = F.struct(*TRACKED)
    return (
        changes
        .withColumn("_n", F.row_number().over(same_change)).where("_n = 1")
        .withColumn("_before", F.lag(state).over(timeline))
        .where(~state.eqNullSafe(F.col("_before")))         # same values again: not a new version
        .withColumn("valid_to", F.lead("changed_at").over(timeline))
        .select(
            F.xxhash64("product_id", "changed_at").alias("product_key"),
            "product_id", *TRACKED,
            F.col("changed_at").alias("valid_from"), "valid_to",
            F.col("valid_to").isNull().alias("is_current"))
    )


def merge_versions(spark, versions):
    """Bring silver.products to the new history in one atomic operation, touching only what changed."""
    versions.createOrReplaceTempView("versions")
    changed = " OR ".join(f"NOT (t.{column} <=> s.{column})" for column in [*TRACKED, "valid_to"])
    spark.sql(f"""
        MERGE INTO silver.products t USING versions s ON t.product_key = s.product_key
        WHEN MATCHED AND ({changed}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE THEN DELETE""")
