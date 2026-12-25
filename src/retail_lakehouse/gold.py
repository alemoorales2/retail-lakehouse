"""Gold: a star schema for sales analysis, rebuilt from silver on every run.

``CREATE OR REPLACE`` is atomic for each table: readers see the old version or the new one, and the
previous versions stay available through time travel. Key -1 stands for "unknown", so a sale
is never lost because a dimension has no match.
"""

STATEMENTS = {
    "dim_date": """
        SELECT CAST(date_format(day, 'yyyyMMdd') AS INT) AS date_key, day AS date, year(day) AS year,
               month(day) AS month, weekofyear(day) AS week, date_format(day, 'EEEE') AS weekday,
               weekday(day) >= 5 AS is_weekend
        FROM (SELECT explode(sequence(min(to_date(sold_at)), max(to_date(sold_at)))) AS day
              FROM silver.sales_lines)""",
    "dim_store": """
        SELECT xxhash64(store_id) AS store_key, store_id, name, city, region FROM silver.stores
        UNION ALL SELECT -1, NULL, 'Unknown', NULL, NULL""",
    "dim_customer": """
        SELECT xxhash64(customer_id) AS customer_key, customer_id, email_code, age_band, province_code
        FROM silver.customers
        UNION ALL SELECT -1, NULL, NULL, 'No loyalty card', NULL""",
    "dim_product": """
        SELECT product_key, product_id, name, category, supplier, list_price, valid_from, valid_to, is_current
        FROM silver.products
        UNION ALL SELECT -1, NULL, 'Unknown', 'Unknown', NULL, NULL, NULL, NULL, true""",
    # Returns have a negative quantity, so units and amounts can always be added.
    # The product join picks the version that was valid at the moment of the sale.
    "fact_sales": """
        SELECT s.ticket_id, s.line_id,
               CAST(date_format(s.sold_at, 'yyyyMMdd') AS INT) AS date_key,
               coalesce(st.store_key, -1) AS store_key,
               coalesce(c.customer_key, -1) AS customer_key,
               coalesce(p.product_key, -1) AS product_key,
               s.type = 'RETURN' AS is_return,
               IF(s.type = 'RETURN', -s.quantity, s.quantity) AS units,
               s.amount,
               CAST(IF(s.type = 'RETURN', -s.quantity, s.quantity) * p.list_price AS DECIMAL(12,2)) AS list_amount
        FROM silver.sales_lines s
        LEFT JOIN gold.dim_store st ON s.store_id = st.store_id
        LEFT JOIN gold.dim_customer c ON s.customer_id = c.customer_id
        LEFT JOIN gold.dim_product p ON s.product_id = p.product_id
              AND s.sold_at >= p.valid_from AND (s.sold_at < p.valid_to OR p.valid_to IS NULL)""",
}
CLUSTERING = {"fact_sales": "CLUSTER BY (date_key, store_key)"}     # liquid clustering, no partitions


def build(spark):
    for table, query in STATEMENTS.items():
        spark.sql(f"CREATE OR REPLACE TABLE gold.{table} USING delta {CLUSTERING.get(table, '')} AS {query}")
