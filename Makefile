.PHONY: help test test-go test-ts test-frontend test-docker test-e2e build build-go build-ts build-frontend run run-ts docker-build docker-up docker-down fmt lint

help:
	@echo "ITOM System - Make targets:"
	@echo "  test           Run all tests (Go + TypeScript)"
	@echo "  test-go        Run Go pipeline tests"
	@echo "  test-ts        Run TypeScript tests"
	@echo "  test-docker    Run Go + TypeScript tests inside Docker containers"
	@echo "  test-e2e       Run cross-repo ITOM <-> ITSM E2E smoke test"
	@echo "  build          Build all (Go + TypeScript + Frontend)"
	@echo "  build-go       Build Go pipeline binary"
	@echo "  build-ts       Build TypeScript backend"
	@echo "  build-frontend Build React frontend"
	@echo "  run            Run Go pipeline server locally"
	@echo "  run-ts         Run TypeScript orchestrator + service-map server"
	@echo "  docker-build   Build Docker images"
	@echo "  docker-up      Start services with docker-compose"
	@echo "  docker-down    Stop services"
	@echo "  fmt            Format Go and TypeScript code"
	@echo "  lint           Lint Go and TypeScript code"

test: test-go test-ts

test-go:
	go test -v ./go/...

test-ts:
	cd ts && npm test

test-docker:
	docker run --rm -v "$(CURDIR):/app" -w /app golang:1.24-alpine sh -c "go vet ./go/... && go test -v ./go/... && go build -o /tmp/itom-pipeline ./go/cmd/pipeline"
	docker run --rm -v "$(CURDIR)/ts:/app" -w /app node:20-alpine sh -c "npm run build && npm test"

test-e2e:
	docker run --rm -v "$(CURDIR):/app" -w /app node:20-alpine node scripts/e2e-cross-repo.mjs --mock-smoke

build: build-go build-ts build-frontend

build-go:
	go build -o bin/itom-pipeline ./go/cmd/pipeline

build-ts:
	cd ts && npm run build

build-frontend:
	cd ts/frontend && npm run build

run:
	go run ./go/cmd/pipeline

run-ts:
	cd ts && npm start

docker-build:
	docker compose build

docker-up:
	docker compose up -d

docker-down:
	docker compose down

fmt:
	go fmt ./go/...
	cd ts && npx prettier --write .

lint:
	golangci-lint run ./go/...
	cd ts && npx eslint .
