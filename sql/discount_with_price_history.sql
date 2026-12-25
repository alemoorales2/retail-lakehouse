-- Discount given over the list price, by category: with the price valid on the day of each sale,
-- and with today's price only, which is what a dimension without history would give.
SELECT p.category,
       round(1 - sum(f.amount) / sum(f.list_amount), 4) AS with_history,
       round(1 - sum(f.amount) / sum(f.units * today.list_price), 4) AS current_price_only
FROM gold.fact_sales f
JOIN gold.dim_product p USING (product_key)
JOIN gold.dim_product today ON today.product_id = p.product_id AND today.is_current
GROUP BY p.category
ORDER BY current_price_only DESC
