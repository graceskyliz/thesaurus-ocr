CREATE EXTERNAL TABLE IF NOT EXISTS fact_invoices (
  invoice_id string,
  provider_id string,
  provider_name string,
  invoice_date date,
  currency string,
  subtotal decimal(18,2),
  tax_total decimal(18,2),
  grand_total decimal(18,2),
  job_id string
)
PARTITIONED BY (year int, month int)
STORED AS PARQUET
LOCATION 's3://tu-bucket-invoices/curated/fact_invoices/';

CREATE EXTERNAL TABLE IF NOT EXISTS fact_items (
  invoice_id string,
  line_no int,
  description string,
  quantity decimal(18,4),
  unit_price decimal(18,4),
  line_total decimal(18,2),
  tax_rate decimal(6,3)
)
PARTITIONED BY (year int, month int)
STORED AS PARQUET
LOCATION 's3://tu-bucket-invoices/curated/fact_items/';
