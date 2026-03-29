.PHONY: install help up generate run-local run-docker check-output clean all

install:
	@./prepare.sh

# BONUS POINT 3
help:
	@echo "Available commands:"
	@echo "  make install       - (Original) Build message generators for all OS"
	@echo "  make up            - Start LocalStack and PostgreSQL via docker compose"
	@echo "  make generate      - Generate messages to the SQS queue using Go"
	@echo "  make run-local     - Run the ETL pipeline locally (requires Python venv)"
	@echo "  make run-docker    - Build and run the ETL pipeline inside a Docker container"
	@echo "  make check-output  - Display the extracted data inside the PostgreSQL database"
	@echo "  make clean         - Stop and remove all containers and volumes"
	@echo "  make all           - Run the complete end-to-end flow (up -> generate -> run-docker)"

up:
	docker compose up -d
	@echo "Waiting for services to be ready..."
	sleep 20

generate:
	go run message_generator.go

run-local:
	pip install -r requirements.txt
	python src/consumer.py

run-docker:
	docker build -t sqs-etl-tool .
	docker run --rm --network host --env-file .env sqs-etl-tool

check-output:
	@echo "Fetching records from the 'trips' table..."
	docker compose exec db psql -U admin -d test_db -c "SELECT * FROM trips;"

clean:
	docker compose down -v
	docker rmi sqs-etl-tool || true

all: up generate run-docker