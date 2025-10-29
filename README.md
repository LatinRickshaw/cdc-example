# IoT CDC Demo - Steel Thread Implementation

This project demonstrates complex IoT sensor data flowing at volume into MySQL (RDS), which then gets consumed into a data lake using CDC (Change Data Capture) patterns.

## Overview

This is a **steel thread** implementation - a simple, end-to-end demonstration of the technology stack. It's functional but not production-ready.

## Architecture

```
┌─────────┐     ┌───────┐     ┌──────────┐     ┌───────┐     ┌───────────┐
│ Faker   │────▶│ MySQL │────▶│ Debezium │────▶│ Kafka │────▶│ Data Lake │
│ (Python)│     │  RDS  │     │   CDC    │     │       │     │ (Parquet) │
└─────────┘     └───────┘     └──────────┘     └───────┘     └───────────┘
```

## Components

### Faker Container
- Python application generating fake IoT sensor data
- Produces multiple parallel streams of data
- Creates database schema automatically
- CLI interface for control (start, stop, stats)
- Supports 5 sensor types: temperature, humidity, pressure, light, motion
- Configurable data generation rate

### MySQL Container (RDS)
- MySQL 8.0 with binary logging enabled
- Configured for CDC with GTID mode
- Contains `devices` and `sensor_readings` tables
- Binary log captures all changes for CDC

### Debezium Container (CDC)
- Debezium Connect platform
- MySQL connector configured for CDC
- Captures changes from binary log
- Streams changes to Kafka topics
- Uses transactional outbox pattern

### Kafka Container
- Confluent Kafka with Zookeeper
- Receives CDC events from Debezium
- Topics: `iot.iot_sensors.sensor_readings`, `iot.iot_sensors.devices`
- Single broker configuration (simplified)

### Data Lake Container
- Python Kafka consumer
- Writes to Iceberg-style partitioned structure
- Parquet file format with Snappy compression
- Time-based partitioning (year/month/day/hour)
- Buffered writes for efficiency

## Quick Start

See [QUICKSTART.md](QUICKSTART.md) for detailed setup instructions.

See [VIEWING_DATA.md](VIEWING_DATA.md) for how to inspect data at each stage of the pipeline.

```bash
# Start all services
make up

# Initialize database
make init-faker

# Register CDC connector
make register-cdc

# Start generating data
make faker-cli
> start 5

# View statistics
make stats
```

## Features Implemented

- ✅ High-rate IoT data generation
- ✅ Multiple parallel data streams
- ✅ Automatic schema creation
- ✅ CLI control interface
- ✅ MySQL with CDC enabled
- ✅ Debezium CDC connector
- ✅ Kafka streaming
- ✅ Iceberg-style partitioned data lake
- ✅ Parquet file format
- ✅ Docker Compose orchestration
- ✅ Makefile for easy commands

## What's NOT Included (Production Requirements)

This is a steel thread, so the following are intentionally simplified or omitted:

- ❌ Authentication/Authorization
- ❌ Encryption (TLS/SSL)
- ❌ High availability/replication
- ❌ Error recovery/retry logic
- ❌ Monitoring and observability
- ❌ Schema registry
- ❌ Data validation
- ❌ Backup and recovery
- ❌ Resource limits and tuning
- ❌ Full Iceberg table format with catalog

## Technology Stack

- **Python 3.11** - Application logic
- **MySQL 8.0** - RDS/Database
- **Debezium 2.4** - CDC platform
- **Kafka 7.5** - Message streaming
- **PyArrow** - Parquet file handling
- **Docker Compose** - Orchestration

## Project Structure

```
cdc-example/
├── docker-compose.yml          # Service orchestration
├── Makefile                    # CLI commands
├── README.md                   # This file
├── QUICKSTART.md              # Setup guide
├── faker/                     # Data generator
│   ├── Dockerfile
│   ├── requirements.txt
│   └── sensor_faker.py
├── mysql/                     # MySQL config
│   └── conf.d/
│       └── mysql.cnf
├── debezium/                  # CDC connector
│   └── register-connector.sh
└── datalake/                  # Data lake consumer
    ├── Dockerfile
    ├── requirements.txt
    └── lake_consumer.py
```

## License

This is a demonstration project for educational purposes.
