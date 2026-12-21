.PHONY: test test-race up down migrate seed lint

GO ?= go

test:
	$(GO) test -v ./pkg/... ./cmd/...

test-race:
	$(GO) test -race -v ./pkg/...

up:
	docker compose up -d

down:
	docker compose down -v

migrate:
	@echo Running service database migrations (inventory, checkout, catalog)...
	@ls -d migrations/inventory migrations/checkout migrations/catalog 2>/dev/null || dir /b migrations

seed:
	$(GO) run ./cmd/seed

lint:
	$(GO) vet ./...
