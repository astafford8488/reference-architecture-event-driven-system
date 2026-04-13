.PHONY: up down logs test lint upload-sample status clean build topics db-shell help

help: ## Show this help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

up: ## Start all services in detached mode
	docker-compose up -d

down: ## Stop all services and remove volumes
	docker-compose down -v

logs: ## Follow logs from all services
	docker-compose logs -f

build: ## Build all Docker images
	docker-compose build

test: ## Run the test suite
	docker-compose exec api python -m pytest tests/ -v --tb=short
	docker-compose exec worker-classifier python -m pytest tests/ -v --tb=short

lint: ## Run ruff linter and mypy type checker
	docker-compose exec api ruff check .
	docker-compose exec api mypy . --ignore-missing-imports

upload-sample: ## Upload a sample document to the API
	@echo "Uploading sample document..."
	@curl -s -X POST http://localhost:8000/api/v1/documents/upload \
		-F "file=@scripts/sample.txt" | python -m json.tool 2>/dev/null || \
		(echo "Creating sample file first..." && \
		echo "INVOICE #12345\nDate: 2026-01-15\nVendor: Acme Corp\nAmount: \$$1,250.00\nDescription: Professional services - January 2026" > scripts/sample.txt && \
		curl -s -X POST http://localhost:8000/api/v1/documents/upload \
			-F "file=@scripts/sample.txt" | python -m json.tool)

status: ## Check the status of all documents
	@curl -s http://localhost:8000/api/v1/documents | python -m json.tool

clean: ## Remove all volumes, temp files, and build artifacts
	docker-compose down -v --remove-orphans
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete 2>/dev/null || true
	find . -type d -name ".pytest_cache" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name ".mypy_cache" -exec rm -rf {} + 2>/dev/null || true
	rm -f scripts/sample.txt

topics: ## List all Kafka topics
	docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list

db-shell: ## Open a psql shell to the database
	docker-compose exec postgres psql -U docprocess -d docprocess

.DEFAULT_GOAL := help
