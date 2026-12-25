"""Small tables, one idea at a time."""
import hashlib
import hmac
from datetime import datetime
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from retail_lakehouse import privacy, quality, scd2

COLUMNS = "product_id string, name string, category string, supplier string, list_price decimal(10,2), " \
          "changed_at timestamp, _ingested_at timestamp, _source_file string"


def change(price, changed, arrived, product="P1"):
    return (product, "Milk", "Dairy", "S1", Decimal(price), datetime(2026, 7, changed), datetime(2026, 7, arrived), "f")


def history(spark, changes):
    rows = scd2.build_versions(spark.createDataFrame(changes, COLUMNS)).orderBy("valid_from").collect()
    return [(str(r.list_price), r.valid_from.day, r.valid_to and r.valid_to.day, r.is_current) for r in rows]


def test_each_price_change_opens_a_version(spark):
    assert history(spark, [change("1.00", 1, 1), change("1.10", 10, 10)]) == [
        ("1.00", 1, 10, False), ("1.10", 10, None, True)]


def test_late_change_takes_its_place_in_the_middle(spark):
    late = [change("1.00", 1, 1), change("1.30", 20, 20), change("1.10", 10, 25)]
    assert history(spark, late) == [("1.00", 1, 10, False), ("1.10", 10, 20, False), ("1.30", 20, None, True)]


def test_same_values_do_not_open_a_version(spark):
    assert history(spark, [change("1.00", 1, 1), change("1.00", 5, 5)]) == [("1.00", 1, None, True)]


def test_a_correction_of_the_same_change_wins(spark):
    assert history(spark, [change("1.00", 1, 1), change("1.05", 1, 3)]) == [("1.05", 1, None, True)]


@pytest.mark.parametrize("email", ["ana@example.com", "josé.muñoz@example.com", ""])
def test_hmac_matches_the_standard_library(spark, email):
    ours = spark.range(1).select(privacy.hmac_sha256(F.lit(email), "secret")).first()[0]
    assert ours == hmac.new(b"secret", email.encode(), hashlib.sha256).hexdigest()


def test_pseudonymise_reduces_personal_data(spark):
    raw = spark.createDataFrame(
        [("C1", "Ana Ruiz", " Ana@Example.com ", "+34 000 111 222", "1990-07-02", "29010", "2026-07-01T00:00:00", "f", None)],
        "customer_id string, full_name string, email string, phone string, birth_date string, "
        "postal_code string, updated_at string, _source_file string, _ingested_at timestamp")
    row = privacy.pseudonymise(raw, "k").first()
    assert set(row.asDict()) == {"customer_id", "email_code", "age_band", "province_code", "updated_at",
                                 "_source_file", "_ingested_at"}
    assert (row.age_band, row.province_code) == ("25 to 39", "29")
    assert row.email_code == hmac.new(b"k", b"ana@example.com", hashlib.sha256).hexdigest()


@pytest.mark.parametrize("kind, quantity, amount, failed", [
    ("SALE", 1, "2.00", []),
    ("RETURN", 1, "-2.00", []),
    ("SALE", 1, "-2.00", ["amount_matches_type"]),
    ("RETURN", 1, "2.00", ["amount_matches_type"]),
    ("SALE", 0, "0.00", ["valid_quantity"]),
    ("SALE", None, None, ["valid_quantity", "amount_matches_type"]),     # null never passes
])
def test_ticket_rules(spark, kind, quantity, amount, failed):
    row = spark.createDataFrame(
        [(None, "T1", datetime(2026, 7, 1), kind, quantity, amount and Decimal(amount), True)],
        "_corrupt_record string, ticket_id string, sold_at timestamp, type string, quantity int, "
        "amount decimal(10,2), _known_product boolean")
    assert quality.check(row, "tickets").first().failed_rules == failed
