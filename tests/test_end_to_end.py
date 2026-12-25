"""The full pipeline on 20 synthetic days: what is planted must be caught, and nothing else."""
import csv
from pathlib import Path

import pytest

from retail_lakehouse import pipeline
from retail_lakehouse.generate import generate


@pytest.fixture(scope="module")
def lake(spark, new_lake):
    landing, checkpoints = new_lake()
    planted = generate(landing, days=20, tickets=1_500, customers=200, error_rate=0.05, seed=3)
    pipeline.run(spark, landing, checkpoints, run_id="first", max_rejected=1)
    return landing, checkpoints, planted


def value(spark, query):
    return spark.sql(query).first()[0]


def test_every_planted_error_is_caught(spark, lake):
    *_, planted = lake
    caught = {r.error: r.n for r in spark.sql("""
        SELECT concat(source, '.', failed_rules[0]) AS error, count(*) AS n
        FROM silver.quarantine GROUP BY ALL""").collect()}
    caught["duplicated_lines"] = value(spark, "SELECT sum(duplicated) FROM silver.quality_log")
    assert len(planted) == 9
    assert caught == planted


def test_a_second_run_changes_nothing(spark, lake):
    landing, checkpoints, _ = lake
    tables = ["silver.sales_lines", "silver.products", "silver.customers", "silver.quarantine",
              "silver.quality_log", "gold.fact_sales"]
    before = {t: spark.table(t).collect() for t in tables}
    pipeline.run(spark, landing, checkpoints, run_id="second", max_rejected=1)
    for table in tables:
        assert sorted(map(str, spark.table(table).collect())) == sorted(map(str, before[table])), table


def test_replaying_a_batch_does_not_duplicate_sales(spark, lake):
    from retail_lakehouse.silver import load_sales
    count = "SELECT count(*) FROM silver.sales_lines"
    before = value(spark, count)
    load_sales(spark.table("bronze.tickets"), 0, "replay")
    assert value(spark, count) == before


def test_star_keeps_every_sale_and_every_key_exists(spark, lake):
    assert value(spark, "SELECT count(*) FROM gold.fact_sales") == value(spark, "SELECT count(*) FROM silver.sales_lines")
    assert value(spark, "SELECT sum(amount) FROM gold.fact_sales") == value(spark, "SELECT sum(amount) FROM silver.sales_lines")
    for dimension in ("date", "store", "product", "customer"):
        key, table = f"{dimension}_key", f"gold.dim_{dimension}"
        assert value(spark, f"SELECT count(*) - count(DISTINCT {key}) FROM {table}") == 0
        assert value(spark, f"SELECT count(*) FROM gold.fact_sales LEFT ANTI JOIN {table} USING ({key})") == 0
    assert value(spark, "SELECT count(*) FROM gold.fact_sales WHERE product_key = -1 OR store_key = -1") == 0


def test_each_sale_uses_the_price_of_its_day(spark, lake):
    """Tills only give 0, 10, 20 or 30 % off, so any other discount would mean a wrong version."""
    assert value(spark, "SELECT count(*) FROM gold.dim_product WHERE NOT is_current") > 0
    assert value(spark, """
        SELECT count(*) FROM gold.fact_sales
        WHERE least(abs(amount - list_amount), abs(amount - 0.9 * list_amount),
                    abs(amount - 0.8 * list_amount), abs(amount - 0.7 * list_amount)) > 0.006""") == 0


def test_no_personal_data_leaves_bronze(spark, lake):
    landing, *_ = lake
    secrets = set()
    for path in Path(landing, "customers").glob("*.csv"):
        with path.open(encoding="utf-8") as file:
            for row in csv.DictReader(file):
                secrets |= {row["full_name"], row["email"], row["phone"], row["birth_date"]}
    assert len(secrets) > 500
    for layer in ("silver", "gold"):
        for table in spark.catalog.listTables(layer):
            if table.isTemporary:
                continue
            text = "\n".join(map(str, spark.table(f"{layer}.{table.name}").collect()))
            leaked = [secret for secret in secrets if secret in text]
            assert not leaked, f"{layer}.{table.name}: {leaked[:3]}"
