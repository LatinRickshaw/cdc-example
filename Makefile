.PHONY: help up down logs init-faker faker-cli stats register-cdc kafka-topics clean test-generate lake-ls lake-tree lake-read

help:
	@echo "IoT CDC Demo - Available Commands"
	@echo "=================================="
	@echo "  make up            - Start all containers"
	@echo "  make down          - Stop all containers"
	@echo "  make logs          - View logs from all containers"
	@echo "  make init-faker    - Initialize faker database"
	@echo "  make faker-cli     - Open faker CLI to control data generation"
	@echo "  make test-generate - Quick test: generate 100 records"
	@echo "  make stats         - Show database statistics"
	@echo "  make register-cdc  - Register Debezium CDC connector"
	@echo "  make kafka-topics  - List Kafka topics"
	@echo "  make lake-tree     - Show data lake directory structure"
	@echo "  make lake-ls       - List all parquet files in data lake"
	@echo "  make lake-read     - Read sample data from data lake parquet files"
	@echo "  make clean         - Remove all containers and volumes"

up:
	docker-compose up -d
	@echo "Waiting for services to be ready..."
	@sleep 10
	@echo "Services are up! Run 'make init-faker' to initialize the database."

down:
	docker-compose down

logs:
	docker-compose logs -f

init-faker:
	@echo "Initializing faker database..."
	@docker exec cdc-faker python init_db.py

faker-cli:
	@echo "Opening Faker CLI (use 'start [N]' to generate data, 'exit' to quit)..."
	@docker exec -it cdc-faker python sensor_faker.py

stats:
	@docker exec cdc-faker python show_stats.py

test-generate:
	@echo "Testing data generation (will generate ~100 records in 10 seconds)..."
	@docker exec cdc-faker timeout 10 python -c "from sensor_faker import SensorDataGenerator; import time; g = SensorDataGenerator(); g.connect(); g.start_generation(5, 2.0); time.sleep(10)" || true
	@echo "\nTest complete! Check stats with 'make stats'"

register-cdc:
	./debezium/register-connector.sh

kafka-topics:
	docker exec cdc-kafka kafka-topics --list --bootstrap-server localhost:9092

lake-tree:
	@echo "Data Lake Directory Structure:"
	@echo "=============================="
	@docker exec cdc-datalake sh -c "if [ -d /data/lake ]; then find /data/lake -type f -name '*.parquet' | head -20; else echo 'No data lake files yet. Generate data first!'; fi"

lake-ls:
	@echo "Data Lake Files (with sizes):"
	@echo "=============================="
	@docker exec cdc-datalake sh -c "if [ -d /data/lake ]; then find /data/lake -type f -name '*.parquet' -exec ls -lh {} \; | awk '{print \$$9, \"  Size:\", \$$5}'; else echo 'No data lake files yet. Generate data first!'; fi"

lake-read:
	@echo "Reading sample data from Data Lake..."
	@echo "======================================"
	@docker exec cdc-datalake python read_lake.py

clean:
	docker-compose down -v
	@echo "Cleaned up all containers and volumes"
