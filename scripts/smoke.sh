#!/usr/bin/env bash
# End-to-end check of the running stack: charge, replay, key misuse, decline,
# settlement and reconciliation. Run after `make up`.
set -euo pipefail

GW=${GATEWAY_URL:-http://localhost:8080}
LEDGER=${LEDGER_URL:-http://localhost:8084}
SETTLE=${SETTLEMENT_URL:-http://localhost:8085}
M="m_smoke_$RANDOM"
pass() { printf '  \033[32mok\033[0m   %s\n' "$1"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$1"; exit 1; }

charge() { # key amount -> "status body"
  curl -s -o /tmp/cs_body -w '%{http_code}' "$GW/v1/charges" \
    -H 'Content-Type: application/json' -H "Idempotency-Key: $1" \
    -d "{\"merchant_id\":\"$M\",\"amount_minor\":$2,\"currency\":\"USD\",\"pan\":\"4111111111111111\",\"expiry_month\":12,\"expiry_year\":2030}"
}

eventually() { # needle url: follow-up work runs just after the response
  for _ in $(seq 40); do last=$(curl -s "$2"); [[ $last == *"$1"* ]] && return 0; sleep 0.25; done
  return 1
}
vault_status() { # identity token -> HTTP status, or 000 if the TLS handshake is refused
  local cert=()
  [[ $1 == none ]] || cert=(--cert "/tls/$1/tls.crt" --key "/tls/$1/tls.key")
  docker compose run --rm -T vault-curl -s -o /dev/null -w '%{http_code}' --cacert /tls/gateway/ca.crt \
    ${cert[@]+"${cert[@]}"} -X POST "https://tokenization-vault:8083/v1/tokens/$2/detokenize" 2> /dev/null || true
}

cd "$(dirname "$0")/.."
echo "merchant $M"
code=$(charge k1 1999); body=$(cat /tmp/cs_body)
[[ $code == 200 && $body == *'"APPROVED"'* ]] && pass "approve (200)" || fail "approve: $code $body"
[[ $body != *4111111111111111* ]] && pass "response carries token, not PAN" || fail "PAN leaked: $body"

code=$(charge k1 1999); [[ $code == 200 && $(cat /tmp/cs_body) == "$body" ]] && pass "replay returns identical body" || fail "replay: $code"
code=$(charge k1 2500); [[ $code == 422 ]] && pass "same key, different body (422)" || fail "key reuse: $code"
code=$(charge k2 99999999); [[ $code == 402 && $(cat /tmp/cs_body) == *'"51"'* ]] && pass "insufficient funds (402, 51)" || fail "decline: $code $(cat /tmp/cs_body)"
code=$(charge k3 500); [[ $code == 200 ]] && pass "second approval" || fail "second approval: $code"

id=$(echo "$body" | sed 's/.*"charge_id":"\([^"]*\)".*/\1/')
[[ $(curl -s "$GW/v1/charges/$id?merchant_id=$M") == *'"APPROVED"'* ]] && pass "charge can be looked up" || fail "lookup of $id"

eventually '"balance_minor":2499' "$LEDGER/v1/accounts/merchant:$M:receivable/balance" && pass "ledger receivable = 2499" || fail "ledger balance: $last"

token=$(echo "$body" | sed 's/.*"token":"\([^"]*\)".*/\1/')
[[ $(vault_status issuer-connector "$token") == 200 ]] && pass "vault: issuer connector may detokenize" || fail "issuer connector refused"
[[ $(vault_status gateway "$token") == 403 ]] && pass "vault: gateway may not detokenize (403)" || fail "gateway can detokenize"
[[ $(vault_status none "$token") == 000 ]] && pass "vault: no client certificate, no connection" || fail "vault accepts anonymous callers"

lines() { docker compose exec -T postgres psql -U cardswitch -Atc \
  "SELECT count(*) FROM settlement_lines JOIN charges USING (charge_id) WHERE merchant_id = '$M'"; }
for _ in $(seq 40); do [[ $(lines) == 2 ]] && break; sleep 0.5; done # settlement consumes the approvals
curl -s -X POST "$SETTLE/v1/batches/close?force=true" > /dev/null
batches=$(curl -s "$SETTLE/v1/batches?merchant_id=$M")
[[ $batches == *'"total_minor":2499'* && $batches == *'"RECONCILED"'* ]] && pass "batch settled and reconciled" || fail "settlement: $batches"
cash=$(curl -s "$LEDGER/v1/accounts/merchant:$M:cash/balance")
[[ $cash == *'"balance_minor":2499'* ]] && pass "merchant cash = 2499 after settlement" || fail "cash: $cash"
