-- Average sales per day in each region, on working days and at weekends.
SELECT s.region,
       round(sum(f.amount) FILTER (WHERE NOT d.is_weekend)
             / count(DISTINCT d.date) FILTER (WHERE NOT d.is_weekend), 2) AS working_day,
       round(sum(f.amount) FILTER (WHERE d.is_weekend)
             / count(DISTINCT d.date) FILTER (WHERE d.is_weekend), 2) AS weekend_day
FROM gold.fact_sales f
JOIN gold.dim_store s USING (store_key)
JOIN gold.dim_date d USING (date_key)
GROUP BY s.region
ORDER BY weekend_day DESC
