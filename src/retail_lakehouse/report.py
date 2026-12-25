"""What the console shows after each step."""


def line(step, text):
    print(f"[{step}] {text}", flush=True)


def silver(spark, planted):
    count = lambda table, where="true": spark.table(f"silver.{table}").where(where).count()
    line("silver", f"{count('sales_lines'):,} sales lines, {count('customers'):,} customers, "
                   f"{count('products', 'is_current'):,} products with {count('products'):,} price versions")
    caught = {f"{row.source}.{row.rule}": row.n for row in spark.sql("""
        SELECT source, failed_rules[0] AS rule, count(*) AS n FROM silver.quarantine
        GROUP BY ALL ORDER BY source, rule""").collect()}
    caught["duplicated_lines"] = spark.sql("SELECT sum(duplicated) AS n FROM silver.quality_log").first().n or 0
    print(f"  {'error':<34}{'planted':>8}{'caught':>8}")
    for error in sorted(caught.keys() | planted.keys()):
        print(f"  {error:<34}{planted.get(error, 0):>8,}{caught.get(error, 0):>8,}")


def gold(spark):
    rows, tickets, amount = spark.sql(
        "SELECT count(*), count(DISTINCT ticket_id), sum(amount) FROM gold.fact_sales").first()
    line("gold", f"{rows:,} rows in fact_sales, {tickets:,} tickets, {amount:,.2f} € of synthetic sales")
