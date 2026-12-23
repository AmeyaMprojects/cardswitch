#!/usr/bin/env bash
# Proves the crash-recovery paths on the running stack (about a minute):
#   1. ledger down during a charge: the hold is posted once it is back
#   2. gateway and switch killed as the issuer approves: the charge is reversed, the
#      cardholder's money released, and a retry gets a final answer
set -euo pipefail
cd "$(dirname "$0")/.."

GW=${GATEWAY_URL:-http://localhost:8080}
LEDGER=${LEDGER_URL:-http://localhost:8084}
SWITCH=${SWITCH_URL:-http://localhost:8081}
ISSUER=${ISSUER_URL:-http://localhost:8082}
M="m_recovery_$RANDOM"
OUT=$(mktemp)
pass() { printf '  \033[32mok\033[0m   %s\n' "$1"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$1"; exit 1; }
restore() { rm -f "$OUT" "$OUT.code"; docker compose up -d --no-build --no-deps ledger issuer-sim auth-switch gateway > /dev/null 2>&1; }
trap restore EXIT

charge() { # key amount
  curl -s -m 15 -o "$OUT" -w '%{http_code}' "$GW/v1/charges" -H 'Content-Type: application/json' -H "Idempotency-Key: $1" \
    -d "{\"merchant_id\":\"$M\",\"amount_minor\":$2,\"currency\":\"USD\",\"pan\":\"5555555555554444\"}" || true
}
until_ok() { # seconds command...
  local end=$((SECONDS + $1)); shift
  until "$@"; do [ $SECONDS -lt $end ] || return 1; sleep 0.5; done
}
healthy() { [ "$(curl -s -m 2 -o /dev/null -w '%{http_code}' "$1")" = 200 ]; }
available() { curl -s "$ISSUER/v1/accounts/$1" | sed 's/[^0-9]//g'; }
held() { [[ $(curl -s "$LEDGER/v1/accounts/merchant:$M:receivable/balance") == *'"balance_minor":700'* ]]; }

echo "merchant $M"
# Short recovery delay, and an issuer slow enough to kill the gateway mid-charge.
RECOVER_AFTER=20s docker compose up -d --no-build --no-deps gateway > /dev/null 2>&1
until_ok 20 healthy "$GW/healthz" || fail "gateway did not start"

docker compose kill ledger > /dev/null 2>&1
code=$(charge a 700)
[[ $code == 200 ]] && pass "charge approved while the ledger is down" || fail "ledger down: $code $(cat "$OUT")"
TOKEN=$(sed 's/.*"token":"\([^"]*\)".*/\1/' "$OUT")
docker compose start ledger > /dev/null 2>&1

ISSUER_LATENCY_MS=3000 ISSUER_TIMEOUT_MS=5000 docker compose up -d --no-build --no-deps issuer-sim auth-switch > /dev/null 2>&1 # restarts it: balances reset
until_ok 20 healthy "$ISSUER/healthz" || fail "issuer did not start"
until_ok 20 healthy "$SWITCH/healthz" || fail "switch did not start"
before=$(available "$TOKEN")
# The issuer takes the money after 3 s. Kill the switch too: on its own it
# would notice the gateway hang up and reverse straight away.
( charge b 900 > "$OUT.code" ) & req=$!
sleep 1
docker compose kill gateway auth-switch > /dev/null 2>&1
wait $req || true
[[ $(cat "$OUT.code") == 000 ]] || fail "setup: the charge finished before the gateway died; is this machine very busy?"
sleep 4
taken=$(available "$TOKEN")
[[ $((before - taken)) == 900 ]] && pass "issuer holds 900 for a charge the gateway never finished" || fail "setup: balance went from $before to $taken; expected 900 less"

ISSUER_TIMEOUT_MS=5000 RECOVER_AFTER=20s docker compose up -d --no-build --no-deps auth-switch gateway > /dev/null 2>&1
until_ok 20 healthy "$GW/healthz" || fail "gateway did not restart"
code=$(charge b 900)
[[ $code == 409 ]] && pass "retry is told the charge is unresolved (409)" || fail "retry before recovery: $code $(cat "$OUT")"

until_ok 40 held && pass "ledger hold posted after the ledger came back" || fail "hold never posted"
resolved() { [[ $(charge b 900) == 402 && $(cat "$OUT") == *'"REVERSED"'* ]]; }
until_ok 45 resolved && pass "retry gets the final answer (402 REVERSED)" || fail "not recovered: $(cat "$OUT")"
[[ $(available "$TOKEN") == "$before" ]] && pass "issuer released the 900" || fail "balance is $(available "$TOKEN"), want $before"
