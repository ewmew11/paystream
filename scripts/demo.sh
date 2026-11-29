#!/usr/bin/env bash
# Sends a mix of payments through the running stack and prints the outcomes.
# Usage: ./scripts/demo.sh   (after `docker compose up -d`; waits for the stack)
set -euo pipefail

API=${API:-http://localhost:8080}
QUERY=${QUERY:-http://localhost:8081}
LEDGER=${LEDGER:-http://localhost:8082}

# Wait for the stack: right after `docker compose up` the services are still
# connecting to Kafka and Postgres, and payment-query is replaying the topic.
wait_for() { # url name [path]
  for _ in $(seq 1 90); do
    curl -fsS --max-time 5 "$1${3:-/health}" >/dev/null 2>&1 && return 0
    sleep 2
  done
  echo "$2 at $1 did not become healthy. Check: docker compose logs $2" >&2
  exit 1
}
printf "Waiting for services"
for svc in "$API payment-api" "$QUERY payment-query /ready" "$LEDGER ledger-service"; do
  wait_for $svc
  printf "."
done
echo " ready."

pay() { # from to amount_minor currency description [idempotency-key]
  curl -fsS --max-time 15 -X POST "$API/payments" \
    -H "content-type: application/json" \
    -H "idempotency-key: ${6:-$(uuidgen)}" \
    -d "{\"from_account\":\"$1\",\"to_account\":\"$2\",\"amount_minor\":$3,\"currency\":\"$4\",\"description\":\"$5\"}" \
    | sed -E 's/.*"payment_id":"([^"]+)".*/\1/'
}

echo "Sending payments..."
ids=(
  "$(pay acc_alice acc_bob   1250    USD 'coffee')"            # settles
  "$(pay acc_carol acc_alice 500000  USD 'invoice 42')"        # 5,000.00: large + round, rejected
  "$(pay acc_bob   acc_carol 900123  USD 'rent')"              # passes fraud, ledger declines: insufficient funds
  "$(pay acc_alice acc_dave  1000    USD 'wrong currency')"    # currency mismatch
  "$(pay acc_alice acc_alice 1000    USD 'self')"              # self-transfer, rejected
)
# Carol's burst: from her 4th payment in 60s the velocity rule fires (+40),
# which alone isn't enough to reject.
for i in 1 2 3 4; do ids+=("$(pay acc_carol acc_bob $((i * 111)) USD "burst $i")"); done

# A client retry with the same Idempotency-Key returns the same payment.
key=$(uuidgen)
first=$(pay acc_alice acc_bob 999 USD 'retry me' "$key")
second=$(pay acc_alice acc_bob 999 USD 'retry me' "$key")
[ "$first" = "$second" ] && echo "Idempotent retry returned the same payment: $first"
ids+=("$first")

# Poll until every payment reaches a final state (consumers may still be
# joining their groups right after startup).
final() { # id -> prints the view once final, else returns 1
  local body
  body=$(curl -fsS --max-time 5 "$QUERY/payments/$1" 2>/dev/null) || return 1
  case "$body" in *'"status":"settled"'*|*'"status":"rejected"'*|*'"status":"declined"'*) echo "$body" ;; *) return 1 ;; esac
}

echo
printf "%-38s %-10s %s\n" PAYMENT STATUS DETAIL
for id in "${ids[@]}"; do
  view=""
  for _ in $(seq 1 60); do view=$(final "$id") && break; sleep 0.5; done
  if [ -z "$view" ]; then echo "$id still processing after 30s. Check: docker compose logs" >&2; exit 1; fi
  echo "$view" | python3 -c '
import json, sys
p = json.load(sys.stdin)
detail = p.get("decline_reason") or ", ".join(p["fraud_reasons"]) or "-"
pid, status, desc = p["payment_id"], p["status"], p["description"]
print(f"{pid:<38} {status:<10} {desc}: {detail}")'
done
echo
echo "Balances:";      curl -fsS "$LEDGER/accounts";     echo
echo "Ledger check:";  curl -fsS "$LEDGER/ledger/check"; echo
echo "Stats:";         curl -fsS "$QUERY/stats";         echo
