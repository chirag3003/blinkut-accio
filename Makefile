SERVICE ?= gateway
.PHONY: build run test e2e migrate generate seed restock update-product up down

build:
	go build -o bin/ ./services/...

run:
	go run ./services/$(SERVICE)

test:
	go test -count=1 -timeout 30m ./...

e2e:
	go test -count=1 -timeout 30m -v ./tests/integration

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

up:
	docker compose up -d --wait

down:
	docker compose down
