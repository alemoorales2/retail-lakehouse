"""Quality rules, quarantine and the gate that protects gold."""
from pyspark.sql import functions as F

# Each rule is a name and the SQL condition that a good row meets, as in Databricks expectations.
RULES = {
    "tickets": {
        "readable_json": "_corrupt_record IS NULL",
        "ticket_id_present": "ticket_id IS NOT NULL",
        "valid_date": "sold_at IS NOT NULL",
        "valid_quantity": "quantity > 0",
        "amount_matches_type": "(type = 'SALE' AND amount >= 0) OR (type = 'RETURN' AND amount <= 0)",
        "known_product": "_known_product",
    },
    "products": {
        "product_id_present": "product_id IS NOT NULL",
        "valid_date": "changed_at IS NOT NULL",
        "valid_price": "list_price > 0",
    },
    "customers": {
        "customer_id_present": "customer_id IS NOT NULL",
        "valid_birth_date": "age_band IS NOT NULL",
        "valid_date": "updated_at IS NOT NULL",
    },
}


class QualityGateError(RuntimeError):
    """Too many rejected rows: gold keeps its last good version."""


def check(df, source):
    """Add ``failed_rules``. A condition that evaluates to null counts as a failure."""
    failures = [F.when(~F.coalesce(F.expr(rule), F.lit(False)), F.lit(name))
                for name, rule in RULES[source].items()]
    return df.withColumn("failed_rules", F.array_compact(F.array(*failures)))


def passed(df):
    return df.where("size(failed_rules) = 0").drop("failed_rules")


def quarantine(checked, source):
    """Keep each rejected row once, with its original content and the reasons."""
    spark = checked.sparkSession
    rejected = (
        checked.where("size(failed_rules) > 0")
        .select(
            F.sha2(F.concat_ws("|", F.lit(source), "record"), 256).alias("record_id"),
            F.lit(source).alias("source"), "failed_rules", "record", "_source_file", "_ingested_at")
        .dropDuplicates(["record_id"])
    )
    rejected.createOrReplaceTempView("rejected")
    spark.sql("""
        MERGE INTO silver.quarantine t USING rejected s ON t.record_id = s.record_id
        WHEN NOT MATCHED THEN INSERT *""")


def rejected_share(spark):
    """Share of ticket lines rejected in the last run that had new data."""
    row = spark.sql("""
        SELECT sum(rejected) / sum(lines_read) AS share FROM silver.quality_log
        WHERE run_id = (SELECT max_by(run_id, checked_at) FROM silver.quality_log)""").first()
    return float(row.share or 0)


def gate(spark, limit=0.01):
    share = rejected_share(spark)
    if share > limit:
        raise QualityGateError(f"{share:.2%} of the lines were rejected (limit {limit:.0%}). Gold is not updated.")
    return share
