-- Net sales, units and tickets by category. Returns subtract by themselves.
SELECT p.category,
       sum(f.amount) AS sales,
       sum(f.units) AS units,
       count(DISTINCT f.ticket_id) AS tickets
FROM gold.fact_sales f
JOIN gold.dim_product p USING (product_key)
GROUP BY p.category
ORDER BY sales DESC
