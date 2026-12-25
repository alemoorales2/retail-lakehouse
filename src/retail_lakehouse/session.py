"""One Spark session and one set of table names, on a laptop and on Databricks."""
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

LAYERS = ("bronze", "silver", "gold")


def on_databricks():
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def get_spark():
    if on_databricks():
        return SparkSession.builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)     # workers use this same Python
    builder = (
        SparkSession.builder.master("local[*]").appName("retail-lakehouse")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.sources.default", "delta")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", 4)      # small data: 200 partitions would be overhead
        .config("spark.databricks.delta.snapshotPartitions", 2)
        .config("spark.driver.memory", "2g")
        .config("spark.ui.enabled", False)
        .config("spark.ui.showConsoleProgress", False)
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def open_local(spark, root):
    """Use ``root`` as the lakehouse and register the tables that already live there."""
    for layer in LAYERS:
        folder = Path(root).resolve() / layer
        folder.mkdir(parents=True, exist_ok=True)
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {layer} LOCATION '{folder}'")
        for log in folder.glob("*/_delta_log"):
            spark.sql(f"CREATE TABLE IF NOT EXISTS {layer}.{log.parent.name} USING delta LOCATION '{log.parent}'")


def open_catalog(spark, catalog):
    """Use a Unity Catalog catalog, with one schema per layer and a volume for each kind of file."""
    spark.sql(f"USE CATALOG `{catalog}`")
    for layer in LAYERS:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {layer}")
    for volume in ("landing", "checkpoints"):
        spark.sql(f"CREATE VOLUME IF NOT EXISTS bronze.{volume}")
