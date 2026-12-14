#!/bin/sh
# Creates an order through the public API and follows its status until it is
# activated. Usage: scripts/demo.sh [boost|urgent]
set -eu

API="${API:-http://localhost:18080}"
OPTION="${1:-boost}"
TIMEOUT="${TIMEOUT:-60}"

field() { printf '%s' "$1" | sed -n "s/.*\"$2\":\"\([^\"]*\)\".*/\1/p"; }
new_uuid() { uuidgen | tr '[:upper:]' '[:lower:]'; }

printf 'Waiting for order-service at %s ' "$API"
i=0
until curl -fsS -o /dev/null "$API/readyz" 2>/dev/null; do
  i=$((i + 1))
  [ "$i" -le "$TIMEOUT" ] || { printf '\norder-service is not ready: is `make up` running?\n' >&2; exit 1; }
  printf '.'
  sleep 1
done
printf ' ready\n\n'

KEY="$(new_uuid)"
BODY="{\"listing_id\":\"$(new_uuid)\",\"user_id\":\"$(new_uuid)\",\"option_type\":\"$OPTION\"}"

echo "POST /orders  (Idempotency-Key: $KEY)"
RESPONSE="$(curl -fsS -X POST "$API/orders" -H 'Content-Type: application/json' -H "Idempotency-Key: $KEY" -d "$BODY")"
echo "  $RESPONSE"
ORDER_ID="$(field "$RESPONSE" id)"

echo
echo "Same request again, same key: no second order"
REPLAY="$(curl -fsS -X POST "$API/orders" -H 'Content-Type: application/json' -H "Idempotency-Key: $KEY" -d "$BODY")"
[ "$REPLAY" = "$RESPONSE" ] || { echo "  unexpected: the replayed response differs" >&2; exit 1; }
echo "  identical response, order $ORDER_ID"

echo
echo "GET /orders/$ORDER_ID"
last=""
i=0
while :; do
  STATUS="$(field "$(curl -fsS "$API/orders/$ORDER_ID")" status)"
  if [ "$STATUS" != "$last" ]; then
    echo "  status: $STATUS"
    last="$STATUS"
  fi
  case "$STATUS" in
    activated)
      echo
      echo "Order activated."
      echo "  Trace:   http://localhost:16686  (service: order-service)"
      echo "  Topics:  http://localhost:18085/topics"
      echo "  Metrics: http://localhost:19090"
      exit 0
      ;;
    failed)
      echo
      echo "Order failed: the payment was declined (PSP_FAILURE_RATE > 0?)." >&2
      exit 1
      ;;
  esac
  i=$((i + 1))
  [ "$i" -le $((TIMEOUT * 5)) ] || { echo "Timed out waiting for activation." >&2; exit 1; }
  sleep 0.2
done
