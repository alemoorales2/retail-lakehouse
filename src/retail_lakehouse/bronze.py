"""Bronze: every file exactly as it arrived, append only, with its origin and load time."""
from pyspark.sql import functions as F

CORRUPT = "_corrupt_record"
TICKET = f"""ticket_id STRING, store_id STRING, customer_id STRING, sold_at STRING, type STRING,
    lines ARRAY<STRUCT<line_id: STRING, product_id: STRING, quantity: STRING, amount: STRING>>,
    {CORRUPT} STRING"""

# Every value is read as text: a wrong number or date is a problem for silver, not a lost row.
SOURCES = {
    "tickets": ("json", TICKET),
    "products": ("csv", "product_id STRING, name STRING, category STRING, supplier STRING, "
                        "list_price STRING, changed_at STRING"),
    "customers": ("csv", "customer_id STRING, full_name STRING, email STRING, phone STRING, "
                         "birth_date STRING, postal_code STRING, updated_at STRING"),
    "stores": ("csv", "store_id STRING, name STRING, city STRING, region STRING"),
}


def ingest(spark, landing, checkpoints):
    """Load only the files that are new since the last run and return the rows added per table."""
    return {name: _ingest(spark, name, landing, checkpoints) for name in SOURCES}


def _ingest(spark, name, landing, checkpoints):
    file_format, schema = SOURCES[name]
    before = _rows(spark, name)
    reader = spark.readStream.format(file_format).schema(schema)
    if file_format == "csv":
        reader = reader.option("header", True)
    (
        reader.load(f"{landing}/{name}")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .writeStream.option("checkpointLocation", f"{checkpoints}/bronze_{name}")
        .trigger(availableNow=True)         # process what is waiting, then stop
        .toTable(f"bronze.{name}")
        .awaitTermination()
    )
    return _rows(spark, name) - before


def _rows(spark, name):
    """Count the table itself: serverless compute does not always report the rows of a stream."""
    table = f"bronze.{name}"
    return spark.table(table).count() if spark.catalog.tableExists(table) else 0
