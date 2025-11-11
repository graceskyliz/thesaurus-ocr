SELECT provider_name, CAST(SUM(grand_total) AS DECIMAL(18,2)) AS total
FROM fact_invoices
GROUP BY provider_name
ORDER BY total DESC
LIMIT 10;
