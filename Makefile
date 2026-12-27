SERVICE ?= gateway
.PHONY: build run lint test e2e drill load load-combine load-publish test-load load-local migrate generate seed restock update-product dlq-list dlq-inspect dlq-replay dlq-replay-all projection-rebuild projection-recover up down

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

# The load scripts' own Python environment, from pinned and hashed packages.
LOAD_VENV = tests/load/.venv
$(LOAD_VENV)/synced: tests/load/requirements.txt
	uv venv --quiet --clear $(LOAD_VENV)
	uv pip sync --quiet --require-hashes --python $(LOAD_VENV) $<
	touch $@

# One load scenario: make load HOST=https://... SCENARIO=hot-sku PROFILE=small.
# Variables given to make reach run.py in its environment.
load: $(LOAD_VENV)/synced
	@$(LOAD_VENV)/bin/python tests/load/run.py

# Repeated runs side by side, with medians: RUNS="dir dir dir".
load-combine: $(LOAD_VENV)/synced
	@$(LOAD_VENV)/bin/python tests/load/combine.py $(RUNS)

# The sanitized version of a report, under docs/results: RUN=dir.
load-publish: $(LOAD_VENV)/synced
	@$(LOAD_VENV)/bin/python tests/load/publish.py $(RUN)

# The unit tests of the load scripts. They need no Docker.
test-load: $(LOAD_VENV)/synced
	cd tests/load && .venv/bin/python -m unittest discover -s unit -t .
	cd tests/load && .venv/bin/python -m unittest unit.locust_transport

# Every load scenario at small against a local stack of its own.
load-local:
	BLINKUT_LOAD=1 go test -count=1 -timeout 30m -v -run '^TestLoadScenarios$$' ./tests/integration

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

.PHONY: backup restore restore-switch bootstrap prod-seed prod-restock prod-update-product prod-audit fault-slow-inventory fault-kill-consumer rehearse rehearse-clean lint-deploy signoz-load

# Production commands. They act on the Swarm that the docker command talks to,
# with the settings in deploy/.env or DEPLOY_ENV_FILE.
bootstrap:
	@deploy/scripts/bootstrap.sh

prod-seed prod-restock prod-update-product prod-audit:
	@deploy/scripts/admin.sh $(@:prod-%=%) $(ARGS)

# Faults for an exercise, caused from the host and undone by the same command.
fault-slow-inventory:
	@deploy/scripts/fault-slow-inventory.sh "$(SECONDS)"

fault-kill-consumer:
	@deploy/scripts/fault-kill-consumer.sh

# A verified, encrypted, off-host copy of the database, and the way back.
backup:
	@deploy/scripts/backup.sh

restore:
	@deploy/scripts/restore.sh load "$(BACKUP)"

restore-switch:
	@deploy/scripts/restore.sh switch "$(DATABASE)"

# Dashboards, alerts and their email channel into SigNoz. It reads SIGNOZ_URL,
# SIGNOZ_API_KEY_FILE and ALERT_EMAILS: deploy/observability/README.md.
signoz-load:
	@deploy/scripts/signoz-load.sh

# The production commands against a throwaway Swarm inside a container.
# SCENARIOS="rerun restart-node" runs only those, after bootstrap.
rehearse: lint-deploy
	@deploy/rehearsal/run.sh $(SCENARIOS)

# Deletes the images and build cache that rehearsals keep.
rehearse-clean:
	docker volume rm -f blinkut-rehearsal-docker

DEPLOY_SCRIPTS = $(shell find deploy -name '*.sh')
SHELLCHECK ?= $(shell command -v shellcheck || echo docker run --rm -v "$(CURDIR):/mnt:ro" koalaman/shellcheck:v0.11.0)
lint-deploy:
	@for script in $(DEPLOY_SCRIPTS); do bash -n "$$script" || exit 1; done
	@$(SHELLCHECK) -x $(DEPLOY_SCRIPTS)
