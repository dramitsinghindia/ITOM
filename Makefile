.PHONY: help test build run docker-build docker-up docker-down fmt lint

help:
	@echo "ITOM System - Make targets:"
	@echo "  test           Run all tests (Go + TypeScript)"
	@echo "  test-go        Run Go pipeline tests"
	@echo "  test-ts        Run TypeScript tests"
	@echo "  build          Build all (Go + TypeScript)"
	@echo "  build-go       Build Go pipeline binary"
	@echo "  build-ts       Build TypeScript"
	@echo "  run            Run Go pipeline server locally"
	@echo "  run-demo       Run Go pipeline demo (RunDemo)"
	@echo "  docker-build   Build Docker images"
	@echo "  docker-up      Start services with docker-compose"
	@echo "  docker-down    Stop services"
	@echo "  fmt            Format Go and TypeScript code"
	@echo "  lint           Lint Go and TypeScript code"

test: test-go test-ts

test-go:
	go test -v ./go/pipeline/...

test-ts:
	cd ts && npm test

build: build-go build-ts

build-go:
	go build -o bin/itom-pipeline ./go/pipeline

build-ts:
	cd ts && npm run build

run:
	go run ./go/pipeline

run-demo:
	go run -exec 'bash -c' ./go/pipeline/demo.go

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
