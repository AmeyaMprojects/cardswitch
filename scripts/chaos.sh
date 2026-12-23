#!/usr/bin/env bash
# Failure-injection helpers for CardSwitch.
set -euo pipefail

case "${1:-}" in
  issuer-crash)
    docker compose kill issuer-sim
    echo "issuer-sim killed; expect breaker to open and reversals on in-flight auths" ;;
  issuer-restore)
    docker compose up -d issuer-sim ;;
  issuer-slow)
    ISSUER_LATENCY_MS="${2:-1500}" docker compose up -d --force-recreate issuer-sim
    echo "issuer latency set to ${2:-1500}ms (switch timeout is 800ms)" ;;
  issuer-flaky)
    ISSUER_FAIL_RATE="${2:-0.3}" docker compose up -d --force-recreate issuer-sim ;;
  check-ledger)
    echo "charges with more than one AUTH_HOLD (want 0 rows):"
    docker compose exec -T postgres psql -U cardswitch -c \
      "SELECT charge_id, COUNT(*) FROM ledger_transactions WHERE kind = 'AUTH_HOLD' GROUP BY 1 HAVING COUNT(*) > 1;"
    echo "unbalanced ledger transactions (want 0 rows):"
    docker compose exec -T postgres psql -U cardswitch -c \
      "SELECT txn_id, SUM(CASE direction WHEN 'DEBIT' THEN amount_minor ELSE -amount_minor END) AS diff
       FROM ledger_entries GROUP BY 1 HAVING SUM(CASE direction WHEN 'DEBIT' THEN amount_minor ELSE -amount_minor END) <> 0;" ;;
  check-stuck)
    echo "charges with no final status, and undelivered outbox work (want 0 and 0 once traffic stops):"
    docker compose exec -T postgres psql -U cardswitch -c \
      "SELECT (SELECT count(*) FROM charges WHERE status IN ('PENDING','REVERSING')) AS unfinished_charges,
              (SELECT count(*) FROM outbox WHERE delivered_at IS NULL) AS undelivered;"
    echo "approved charges without a ledger hold (want 0 rows):"
    docker compose exec -T postgres psql -U cardswitch -c \
      "SELECT c.charge_id FROM charges c WHERE c.status = 'APPROVED'
       AND NOT EXISTS (SELECT 1 FROM ledger_transactions t WHERE t.charge_id = c.charge_id AND t.kind = 'AUTH_HOLD') LIMIT 20;" ;;
  *)
    echo "usage: $0 {issuer-crash|issuer-restore|issuer-slow [ms]|issuer-flaky [rate]|check-ledger|check-stuck}"; exit 1 ;;
esac
