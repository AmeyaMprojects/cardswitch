.PHONY: up down logs smoke recovery monitoring test test-go test-java test-integration load dup-test

GO_SERVICES := gateway auth-switch issuer-sim
JAVA_SERVICES := tokenization-vault ledger settlement

up:
	docker compose up -d --build

down:
	docker compose --profile monitoring down -v

logs:
	docker compose logs -f

smoke:
	./scripts/smoke.sh

recovery:
	./scripts/recovery.sh

# Prometheus on :9090, Grafana with the CardSwitch dashboard on :3000.
monitoring:
	docker compose --profile monitoring up -d prometheus grafana

test: test-go test-java

test-go: $(GO_SERVICES:%=test-go-%)
test-java: $(JAVA_SERVICES:%=test-java-%)

# Dependencies are cached in Docker volumes. `make -j3 test` runs suites in parallel.
test-go-%:
	docker run --rm -v cardswitch-gomod:/go/pkg/mod -v cardswitch-gobuild:/root/.cache/go-build -v "$(CURDIR)/services/$*":/s -w /s golang:1.22 go test -race ./...

test-java-%:
	docker run --rm -v cardswitch-m2:/root/.m2 -v "$(CURDIR)/services/$*":/s -w /s maven:3.9-eclipse-temurin-21 mvn -q -B test

test-integration:
	./scripts/integration.sh

load:
	docker run --rm -i --network host -e BASE_URL=http://localhost:8080 -e RATE=$(or $(RATE),100) -e DURATION=$(or $(DURATION),60s) grafana/k6:0.54.0 run - < loadtest/charge.js

dup-test:
	docker run --rm -i --network host -e BASE_URL=http://localhost:8080 -e RUN=$$RANDOM grafana/k6:0.54.0 run - < loadtest/duplicate_retries.js
