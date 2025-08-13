# Makefile for Data Pipeline

.PHONY: build run clean test deps help

# Default target
help:
	@echo "Available targets:"
	@echo "  build    - Build the application"
	@echo "  run      - Run the application (requires TABLE variable)"
	@echo "  clean    - Clean build artifacts"
	@echo "  test     - Run tests"
	@echo "  deps     - Download dependencies"
	@echo "  fmt      - Format code"
	@echo "  lint     - Run linter"
	@echo ""
	@echo "Example usage:"
	@echo "  make run TABLE=users"
	@echo "  make build"

# Build the application
build:
	go build -o data-pipeline .

# Run the application
run:
	@if [ -z "$(TABLE)" ]; then \
		echo "Error: TABLE variable is required"; \
		echo "Usage: make run TABLE=your_table_name"; \
		exit 1; \
	fi
	go run . -table $(TABLE)

# Clean build artifacts
clean:
	rm -f data-pipeline
	go clean

# Run tests
test:
	go test -v ./...

# Download dependencies
deps:
	go mod download
	go mod tidy

# Format code
fmt:
	go fmt ./...

# Run linter (requires golangci-lint)
lint:
	golangci-lint run

# Install development tools
tools:
	go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest

# Docker build (optional)
docker-build:
	docker build -t data-pipeline .

# Show current configuration
config:
	@echo "Current configuration:"
	@grep -v "PASSWORD" .env || echo "No .env file found"
