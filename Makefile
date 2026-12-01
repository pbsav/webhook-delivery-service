.PHONY: run receiver build test test-race test-e2e test-integration vet fmt up monitoring-up monitoring-check load-api load-idempotency load-delivery down logs db-up migrate-up migrate-down migrate-version

run:
	go run ./cmd/app

receiver:
	go run ./cmd/receiver

build:
	go build -o bin/ ./cmd/app ./cmd/receiver

test:
	go test ./...

test-race:
	go test -race -count=1 -timeout=3m ./...


test-e2e:
	go test -count=1 -timeout=12m -v ./tests/e2e -args -compose

test-integration:
	go test -count=1 -v ./tests/integration ./internal/repository/postgres ./internal/postgres

vet:
	go vet ./...

fmt:
	gofmt -w cmd internal tests

up:
	docker compose run --rm migrate up
	docker compose up --build -d

monitoring-up:
	docker compose --profile monitoring up --build -d

monitoring-check:
	docker compose --profile monitoring run --rm --no-deps --entrypoint promtool prometheus check config /etc/prometheus/prometheus.yml
	docker compose --profile monitoring run --rm --no-deps --entrypoint promtool --workdir /etc/prometheus prometheus test rules alerts.test.yml

load-api:
	docker compose --profile loadtest run --rm k6 run /scripts/api.js

load-idempotency:
	docker compose --profile loadtest run --rm k6 run /scripts/idempotency.js

load-delivery:
	docker compose --profile loadtest run --rm k6 run /scripts/delivery.js

down:
	docker compose --profile monitoring --profile loadtest down

logs:
	docker compose logs -f app

db-up:
	docker compose up -d postgres

migrate-up:
	docker compose run --rm migrate up

# Откатывает последнюю миграцию с удалением её данных.
migrate-down:
	docker compose run --rm migrate down 1

migrate-version:
	docker compose run --rm migrate version
