SELECT year, month, CAST(SUM(grand_total) AS DECIMAL(18,2)) AS total_spend
FROM fact_invoices
GROUP BY year, month
ORDER BY year, month;
