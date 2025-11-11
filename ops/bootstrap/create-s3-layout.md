# Estructura sugerida de S3

- s3://<BUCKET>/raw/        → PDFs originales subidos con presign
- s3://<BUCKET>/processed/  → JSON crudos de Textract (por JobId)
- s3://<BUCKET>/curated/    → Parquet "tabular" para Athena:
  - curated/fact_invoices/year=YYYY/month=MM/part-*.parquet
  - curated/fact_items/year=YYYY/month=MM/part-*.parquet
- s3://<BUCKET>/athena/results/ → salida de consultas de Athena
