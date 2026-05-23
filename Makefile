SHELL := /bin/bash

KAFKA_CONTAINER := eip-kafka
BROKER := localhost:9092

.PHONY: up down restart ps logs ui topics test fmt vet tidy clean help

help:
	@echo "Targets:"
	@echo "  make up                       Start Kafka + Redpanda Console"
	@echo "  make down                     Stop everything (keeps volumes)"
	@echo "  make ps                       Show container status"
	@echo "  make logs                     Tail Kafka logs"
	@echo "  make ui                       Open Redpanda Console at http://localhost:8080"
	@echo "  make topics SECTION=NN        Create topics for a section (runs sections/NN-*/topics.sh)"
	@echo "  make test SECTION=NN          Run a section's integration tests"
	@echo "  make fmt / vet / tidy         Standard Go hygiene across the workspace"
	@echo "  make clean                    docker compose down -v (DESTROYS Kafka data)"

up:
	docker compose up -d
	@echo "Waiting for Kafka to be ready..."
	@for i in {1..30}; do \
	  if docker exec $(KAFKA_CONTAINER) kafka-topics.sh --bootstrap-server $(BROKER) --list >/dev/null 2>&1; then \
	    echo "Kafka is ready."; exit 0; \
	  fi; sleep 1; \
	done; echo "Kafka did not become ready in time"; exit 1

down:
	docker compose down

restart: down up

ps:
	docker compose ps

logs:
	docker compose logs -f kafka

ui:
	@command -v open >/dev/null && open http://localhost:8080 || echo "Visit http://localhost:8080"

# Resolve the section directory from SECTION=NN (e.g. SECTION=05 → sections/05-*).
SECTION_DIR = $(shell find sections -maxdepth 1 -type d -name "$(SECTION)-*" | head -1)

topics:
	@if [ -z "$(SECTION)" ]; then echo "Usage: make topics SECTION=NN"; exit 1; fi
	@if [ -z "$(SECTION_DIR)" ]; then echo "No section matching $(SECTION)-*"; exit 1; fi
	@echo "Running $(SECTION_DIR)/topics.sh"
	@bash $(SECTION_DIR)/topics.sh

test:
	@if [ -z "$(SECTION)" ]; then echo "Usage: make test SECTION=NN"; exit 1; fi
	@if [ -z "$(SECTION_DIR)" ]; then echo "No section matching $(SECTION)-*"; exit 1; fi
	cd $(SECTION_DIR) && go test ./...

fmt:
	gofmt -w .

vet:
	go vet ./...

tidy:
	@for d in sections/*/ shared/; do \
	  echo "tidy $$d"; (cd $$d && go mod tidy); \
	done

clean:
	docker compose down -v
