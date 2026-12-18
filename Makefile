.PHONY: help test test-go test-ts test-frontend build build-go build-ts build-frontend run run-ts docker-build docker-up docker-down fmt lint

help:
	@echo "ITOM System - Make targets:"
	@echo "  test           Run all tests (Go + TypeScript)"
	@echo "  test-go        Run Go pipeline tests"
	@echo "  test-ts        Run TypeScript tests"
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
