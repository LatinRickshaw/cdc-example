# IoT CDC Demo - Quick Start Guide

This is a simple steel thread demonstration of an IoT sensor data pipeline using Change Data Capture (CDC) pattern.

## Architecture

```
Faker → MySQL → Debezium (CDC) → Kafka → Data Lake (Parquet)
```

## Components

1. **Faker**: Python application that generates fake IoT sensor data
2. **MySQL**: Database with binary logging enabled for CDC
3. **Debezium**: CDC connector that captures changes from MySQL
4. **Kafka**: Message broker for streaming CDC events
5. **Data Lake**: Consumer that writes data to partitioned Parquet files (Iceberg-style)

## Quick Start

### 1. Start all services

```bash
make up
```

This will start:
- MySQL (port 3306)
- Kafka (port 9092)
- Debezium Connect (port 8083)
- Faker container
- Data Lake consumer

### 2. Initialize the database schema

```bash
make init-faker
```

This creates:
- Database tables (devices, sensor_readings)
- 10 fake IoT devices

### 3. Register the CDC connector

```bash
make register-cdc
```

This configures Debezium to capture changes from MySQL and stream them to Kafka.

### 4. Start generating data

Open the Faker CLI:

```bash
make faker-cli
```

In the CLI, run:
```
> start 5
```

This starts 5 parallel data streams generating ~10 sensor readings per second.

Press `Ctrl+C` to stop generation, then type `exit` to leave the CLI.

### 5. View statistics

```bash
make stats
```

### 6. Check Kafka topics

```bash
make kafka-topics
```

You should see topics like:
- `iot.iot_sensors.sensor_readings`
- `iot.iot_sensors.devices`

### 7. View logs

```bash
make logs
```

## Data Flow

1. **Faker** generates sensor data and inserts into MySQL
2. **MySQL** binary log captures all changes
3. **Debezium** reads binary log and creates CDC events
4. **Kafka** streams CDC events to topics
5. **Data Lake Consumer** reads from Kafka and writes to partitioned Parquet files

## Data Lake Structure

The data lake uses Iceberg-style partitioning:

```
/data/lake/
├── sensor_readings/
│   └── year=2025/
│       └── month=01/
│           └── day=29/
│               └── hour=14/
│                   └── data_*.parquet
└── devices/
    └── unpartitioned/
        └── data_*.parquet
```

## Faker CLI Commands

Once in the faker CLI (`make faker-cli`):

- `init` - Initialize database schema and generate devices
- `start [N]` - Start N parallel data streams (default: 5)
- `stats` - Show current database statistics
- `help` - Show help
- `exit` - Exit the CLI

## Sensor Types

The faker generates data for these sensor types:
- Temperature (-40 to 125°C)
- Humidity (0 to 100%)
- Pressure (300 to 1100 hPa)
- Light (0 to 10000 lux)
- Motion (0 or 1)

## Viewing Data

### MySQL data

```bash
docker exec -it cdc-mysql mysql -uiot_user -piot_pass iot_sensors
```

```sql
SELECT * FROM sensor_readings ORDER BY timestamp DESC LIMIT 10;
```

### Kafka messages

```bash
docker exec cdc-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic iot.iot_sensors.sensor_readings \
  --from-beginning \
  --max-messages 5
```

### Data Lake files

```bash
# Show directory structure
make lake-tree

# List all parquet files with sizes
make lake-ls

# Read and display sample data from parquet files
make lake-read
```

## Cleanup

Stop services:
```bash
make down
```

Remove all data:
```bash
make clean
```

## Quick Test

Want to verify everything works? Run a quick test:

```bash
make test-generate
```

This generates ~100 records in 10 seconds, then shows stats.

## Troubleshooting

### Services not starting
Wait a bit longer - Kafka and Debezium can take 30-60 seconds to fully start.

### CDC connector fails
Make sure MySQL is fully initialized before registering the connector. Try running `make register-cdc` again.

### No data in data lake
1. Check that the CDC connector is registered: `curl http://localhost:8083/connectors`
2. Check Kafka topics have data: `make kafka-topics`
3. Check data lake consumer logs: `docker logs cdc-datalake`
4. The consumer buffers 100 records before writing - generate more data or restart the container to flush

For more troubleshooting help, see [TROUBLESHOOTING.md](TROUBLESHOOTING.md).

## Architecture Notes

This is a **steel thread** implementation - simplified but functional:

- No authentication/security
- Single Kafka broker (no replication)
- Simple file-based data lake (not full Iceberg)
- No error recovery or retry logic
- No monitoring or observability
- No data validation or transformation

For production, you would need:
- Authentication & encryption
- Kafka cluster with replication
- Full Iceberg table format with catalog
- Error handling and retry logic
- Monitoring (Prometheus, Grafana)
- Data quality checks
- Schema registry
- Backup and recovery procedures
