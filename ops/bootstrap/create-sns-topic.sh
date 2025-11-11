#!/usr/bin/env bash
set -e
REGION=${AWS_REGION:-us-east-1}
NAME=${1:-textract-completed}
: "${PUBLIC_CALLBACK_URL:?Debes exportar PUBLIC_CALLBACK_URL=http://IP/api/textract/callback}"

echo "Creando Topic SNS $NAME en $REGION..."
TOPIC_ARN=$(aws sns create-topic --region "$REGION" --name "$NAME" --query TopicArn --output text)
echo "TopicArn: $TOPIC_ARN"

echo "Creando suscripción HTTP → $PUBLIC_CALLBACK_URL ..."
aws sns subscribe \
  --region "$REGION" \
  --topic-arn "$TOPIC_ARN" \
  --protocol http \
  --notification-endpoint "$PUBLIC_CALLBACK_URL" >/dev/null

cat <<EOF

Listo.
1) La API confirmará la suscripción cuando reciba el primer "SubscriptionConfirmation".
2) Copia este ARN en tu .env como SNS_TEXTRACT_TOPIC_ARN:

SNS_TEXTRACT_TOPIC_ARN=$TOPIC_ARN

Recuerda crear/adjuntar el Role para Textract→SNS y poner su ARN en SNS_TEXTRACT_ROLE_ARN.
EOF
