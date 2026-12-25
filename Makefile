SERVICE ?= gateway
.PHONY: build run lint test e2e drill migrate generate seed restock update-product dlq-list dlq-inspect dlq-replay dlq-replay-all projection-rebuild projection-recover up down

build:
	go build -o bin/ ./services/...

run:
	go run ./services/$(SERVICE)

lint:
	@unformatted=$$(gofmt -l cmd docs internal services tests); \
	test -z "$$unformatted" || { echo "gofmt needed: $$unformatted" >&2; exit 1; }
	go vet ./...
	go tool staticcheck ./...

test:
	go test -count=1 -timeout 30m ./...

e2e:
	go test -count=1 -timeout 30m -v ./tests/integration

# A contended sale through a stop of every dependency and service.
drill:
	BLINKUT_DRILL=1 go test -count=1 -timeout 15m -v -run '^TestSaleDrill$$' ./tests/integration

migrate:
	go run ./cmd/migrate

generate:
	go tool sqlc generate

seed:
	go run ./cmd/seed $(ARGS)

restock:
	go run ./cmd/restock $(ARGS)

update-product:
	go run ./cmd/update-product $(ARGS)

dlq-list dlq-inspect dlq-replay dlq-replay-all: export DLQ_SERVICE = $(SERVICE)
dlq-list dlq-inspect dlq-replay dlq-replay-all: export DLQ_SOURCE = $(SOURCE)
dlq-list dlq-inspect dlq-replay dlq-replay-all: export DLQ_ID = $(ID)
dlq-list dlq-inspect dlq-replay dlq-replay-all:
	@case "$$DLQ_SERVICE" in \
		catalog|inventory|checkout|notification) ;; \
		*) echo "SERVICE must be catalog, inventory, checkout, or notification" >&2; exit 1 ;; \
	esac
	@go run "./services/$$DLQ_SERVICE" dlq "$(@:dlq-%=%)" -source "$$DLQ_SOURCE" -id "$$DLQ_ID"

projection-rebuild projection-recover: export PROJECTION_SERVICE = $(SERVICE)
projection-rebuild projection-recover:
	@case "$$PROJECTION_SERVICE" in \
		catalog|inventory) ;; \
		*) echo "SERVICE must be catalog or inventory" >&2; exit 1 ;; \
	esac
	@go run "./services/$$PROJECTION_SERVICE" projection "$(@:projection-%=%)"

up:
	docker compose up -d --wait

down:
	docker compose down
