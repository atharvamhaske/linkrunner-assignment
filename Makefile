# Linkrunner take-home — common tasks.
# Run `make help` for a summary. Typical flow:
#   terminal 1: make chaos
#   terminal 2: make run
#   terminal 3: make send

ADDR       ?= :8080
DB         ?= events.db
DOWNSTREAM ?= http://localhost:9000/events
SHARDS     ?= 8
SEED       ?= 42
N          ?= 10

.PHONY: help tidy run chaos send demo test race build clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-10s\033[0m %s\n", $$1, $$2}'

tidy: ## Resolve dependencies (run once after cloning)
	go mod tidy

run: ## Start the ingest service on $(ADDR)
	go run . --addr $(ADDR) --db $(DB) --downstream $(DOWNSTREAM) --shards $(SHARDS)

chaos: ## Start the flaky downstream on :9000 (deterministic with SEED)
	go run ./chaos/receiver.go --seed=$(SEED)

send: ## Post N events per user to the ingest service
	N=$(N) ./scripts/send.sh

demo: ## End-to-end demo: chaos + service + traffic, then drain
	./scripts/demo.sh

test: ## Run all tests
	go test ./... -v

race: ## Run all tests with the race detector
	go test -race ./... -v

build: ## Build binaries into ./bin
	mkdir -p bin
	go build -o bin/ingest .
	go build -o bin/chaos ./chaos/receiver.go

clean: ## Remove binaries and local databases
	rm -rf bin $(DB) $(DB)-wal $(DB)-shm demo.db demo.db-wal demo.db-shm
