SERVICE ?= gateway
export PATH := $(PATH):$(shell go env GOPATH)/bin

.PHONY: build run test generate up down

build:
	go build -o bin/ ./services/...

run:
	go run ./services/$(SERVICE)

test:
	go test ./...

generate:
	sqlc generate

up:
	docker compose up -d

down:
	docker compose down
