#!/usr/bin/env bash
# Runs the database-backed tests against a throwaway PostgreSQL. Each suite
# gets its own database, so the three run at the same time.
set -euo pipefail
cd "$(dirname "$0")/.."

ID="cardswitch-it-$$"
LOGS=$(mktemp -d)
cleanup() { docker rm -f "$ID" > /dev/null 2>&1 || true; docker network rm "$ID" > /dev/null 2>&1 || true; rm -rf "$LOGS"; }
trap cleanup EXIT

docker network create "$ID" > /dev/null
docker run -d --name "$ID" --network "$ID" --network-alias db \
  -e POSTGRES_DB=cardswitch -e POSTGRES_USER=cardswitch -e POSTGRES_PASSWORD=cardswitch \
  -v "$PWD/infra/postgres:/docker-entrypoint-initdb.d:ro" postgres:16-alpine > /dev/null
# Over TCP: the server that runs the init scripts only listens on a socket.
for _ in $(seq 60); do
  docker exec "$ID" pg_isready -q -h 127.0.0.1 -U cardswitch && break
  sleep 1
done
for db in gateway ledger settlement; do docker exec "$ID" createdb -U cardswitch -T cardswitch "$db"; done

go_suite() {
  docker run --rm --network "$ID" -v cardswitch-gomod:/go/pkg/mod -v cardswitch-gobuild:/root/.cache/go-build -v "$PWD/services/$1:/s" -w /s \
    -e TEST_DATABASE_URL="postgres://cardswitch:cardswitch@db:5432/$1" \
    golang:1.22 go test -race -count=1 -v ./internal/store/
}
java_suite() {
  docker run --rm --network "$ID" -v cardswitch-m2:/root/.m2 -v "$PWD/services/$1:/s" -w /s \
    -e INTEGRATION=1 -e DB_URL="jdbc:postgresql://db:5432/$1" \
    maven:3.9-eclipse-temurin-21 mvn -B -ntp test -Dtest='*IT'
}

go_suite gateway > "$LOGS/gateway" 2>&1 & pids=($!)
java_suite ledger > "$LOGS/ledger" 2>&1 & pids+=($!)
java_suite settlement > "$LOGS/settlement" 2>&1 & pids+=($!)

failed=0; i=0
for s in gateway ledger settlement; do
  if wait "${pids[$i]}"; then
    echo "ok   $s"; grep -E '^(--- PASS|\[(INFO|WARNING)\] Tests run)' "$LOGS/$s" | sort -u
  else
    echo "FAIL $s"; tail -60 "$LOGS/$s"; failed=1
  fi
  i=$((i + 1))
done
exit $failed
