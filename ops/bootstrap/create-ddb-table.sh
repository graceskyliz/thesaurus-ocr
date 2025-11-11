#!/usr/bin/env bash
set -e
REGION=${AWS_REGION:-us-east-1}
TABLE=${DDB_TABLE:-Invoices}

echo "Creando tabla DynamoDB $TABLE en $REGION ..."
aws dynamodb create-table \
  --region "$REGION" \
  --table-name "$TABLE" \
  --attribute-definitions AttributeName=invoice_id,AttributeType=S \
  --key-schema AttributeName=invoice_id,KeyType=HASH \
  --billing-mode PAYPERREQUEST >/dev/null

echo "OK. Tabla creada (PAY_PER_REQUEST)."
