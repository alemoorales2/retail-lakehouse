"""Pseudonymisation of personal data, before it leaves bronze."""
import os

from pyspark.sql import functions as F

from .session import on_databricks

DEMO_KEY = "synthetic-data-only"
BLOCK = 64      # SHA-256 block size in bytes


def load_key(secret_scope=None):
    """Read the key from a Databricks secret scope or from the environment."""
    if secret_scope:
        from databricks.sdk.runtime import dbutils

        return dbutils.secrets.get(secret_scope, "pii-key")
    if on_databricks():
        raise ValueError("Set --secret-scope: the demo key is only for local synthetic data")
    return os.environ.get("RETAIL_PII_KEY", DEMO_KEY)


def hmac_sha256(column, key):
    """HMAC-SHA256 with native Spark functions.

    A plain hash of an email can be reversed by hashing a list of known emails. With a secret key
    that attack is not possible, and the same email still gives the same code, so joins work.
    """
    key = key.encode()
    if len(key) > BLOCK:
        raise ValueError(f"The key must have at most {BLOCK} bytes")
    key = key.ljust(BLOCK, b"\0")
    inner, outer = (F.lit(bytes(byte ^ pad for byte in key)) for pad in (0x36, 0x5C))
    digest = F.unhex(F.sha2(F.concat(inner, F.encode(column, "UTF-8")), 256))
    return F.sha2(F.concat(outer, digest), 256)


def pseudonymise(customers, key):
    """Drop names and phones, code the email, and reduce birth date and postal code."""
    born = F.expr("try_cast(birth_date AS DATE)")
    updated_at = F.expr("try_cast(updated_at AS TIMESTAMP)")
    age = F.floor(F.months_between(updated_at, born) / 12)
    return customers.select(
        F.expr("nullif(trim(customer_id), '')").alias("customer_id"),
        hmac_sha256(F.lower(F.trim("email")), key).alias("email_code"),
        F.when(age < 25, "Under 25").when(age < 40, "25 to 39").when(age < 60, "40 to 59")
        .when(age >= 60, "60 or over").alias("age_band"),
        F.substring("postal_code", 1, 2).alias("province_code"),
        updated_at.alias("updated_at"),
        "_source_file", "_ingested_at",
    )
