# How to View Data in the CDC Pipeline

This guide shows you all the ways to inspect data as it flows through the CDC pipeline.

## 1. Source Data (MySQL)

View the raw data in MySQL:

```bash
# Connect to MySQL
docker exec -it cdc-mysql mysql -uiot_user -piot_pass iot_sensors

# View recent sensor readings
mysql> SELECT * FROM sensor_readings ORDER BY timestamp DESC LIMIT 10;

# Count readings by sensor type
mysql> SELECT sensor_type, COUNT(*) as count FROM sensor_readings GROUP BY sensor_type;

# View devices
mysql> SELECT * FROM devices;
```

Quick stats without logging in:

```bash
make stats
```

Output:
```
==================================================
DATABASE STATISTICS
==================================================
Devices: 20
Total Readings: 11200

Readings by Sensor Type:
  light: 2241
  motion: 2223
  pressure: 2241
  temperature: 2198
  humidity: 2297
==================================================
```

## 2. CDC Events (Kafka)

View the CDC change events as they're captured:

```bash
# List all Kafka topics
make kafka-topics

# View sensor readings topic
docker exec cdc-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic iot.iot_sensors.sensor_readings \
  --from-beginning \
  --max-messages 5

# View devices topic
docker exec cdc-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic iot.iot_sensors.devices \
  --from-beginning \
  --max-messages 5
```

CDC events include:
- `before`: State before change (null for inserts)
- `after`: State after change (null for deletes)
- `op`: Operation type (c=create, u=update, d=delete, r=read/snapshot)
- `source`: Metadata about the change (timestamp, binlog position, etc.)

## 3. Data Lake (Parquet Files)

### View Directory Structure

```bash
make lake-tree
```

Output shows the Iceberg-style partitioning:
```
/data/lake/sensor_readings/year=2025/month=10/day=29/hour=21/data_*.parquet
```

### List All Files with Sizes

```bash
make lake-ls
```

Output:
```
/data/lake/sensor_readings/.../data_1761772206949.parquet  Size: 3.6K
/data/lake/sensor_readings/.../data_1761772207060.parquet  Size: 3.7K
...
```

### Read and Display Sample Data

```bash
make lake-read
```

This command:
- Finds all parquet files
- Shows file metadata (rows, columns, partitions)
- Displays sample records from each file (first 5 rows)
- Provides summary statistics

Output example:
```
================================================================================
TABLE: sensor_readings
================================================================================

📁 File: sensor_readings/year=2025/month=10/day=29/hour=21/data_*.parquet
   Rows: 100
   Columns: id, device_id, sensor_type, value, unit, timestamp
   Partition: year=2025 / month=10 / day=29 / hour=21

   📊 Sample Data (first 5 rows):
   id    device_id sensor_type   value unit            timestamp
   1309 IOT-3DA6DAE4    humidity   90.53    % 2025-10-29T21:02:33Z
   1308 IOT-BBE29B99       light 3668.99  lux 2025-10-29T21:02:33Z
   ...

================================================================================
SUMMARY
================================================================================
Total tables: 1
Total files: 112
Total size: 0.40 MB
Total records: 11100
================================================================================
```

## 4. Data Lake Consumer Logs

Watch the consumer write files in real-time:

```bash
docker logs cdc-datalake -f
```

Output shows each batch being written:
```
✓ Wrote 100 records to /data/lake/sensor_readings/.../data_*.parquet
Stats: 1200 events processed, 1200 records written
```

## 5. Complete Data Flow Example

Let's trace a single sensor reading through the entire pipeline:

### Step 1: Generate Data

```bash
make faker-cli
> start 1
```

This inserts a row into MySQL:
```sql
INSERT INTO sensor_readings (device_id, sensor_type, value, unit)
VALUES ('IOT-ABC123', 'temperature', 25.5, 'C');
```

### Step 2: CDC Captures Change

Debezium reads the MySQL binlog and creates a Kafka event:

```bash
# View the event
docker exec cdc-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic iot.iot_sensors.sensor_readings \
  --max-messages 1
```

Event structure:
```json
{
  "payload": {
    "op": "c",
    "after": {
      "id": 12345,
      "device_id": "IOT-ABC123",
      "sensor_type": "temperature",
      "value": 25.5,
      "unit": "C",
      "timestamp": "2025-10-29T21:00:00Z"
    },
    "source": {
      "db": "iot_sensors",
      "table": "sensor_readings",
      "ts_ms": 1730233200000
    }
  }
}
```

### Step 3: Data Lake Stores

Consumer reads from Kafka and writes to partitioned Parquet:

```bash
make lake-read
```

The record appears in:
```
/data/lake/sensor_readings/year=2025/month=10/day=29/hour=21/data_*.parquet
```

With the data:
```
id    device_id    sensor_type  value  unit  timestamp
12345 IOT-ABC123   temperature  25.5   C     2025-10-29T21:00:00Z
```

## Common Queries

### How many records have been processed?

```bash
make stats                    # MySQL count
make lake-read | grep "Total" # Data lake count
```

### What's the latency?

Compare timestamps:
1. MySQL: `SELECT MAX(timestamp) FROM sensor_readings;`
2. Data Lake: `make lake-read` and check latest timestamp

Typical latency: < 1 second from MySQL insert to Parquet file

### Are there any failed writes?

```bash
docker logs cdc-datalake | grep "✗"
```

### How much data is in the lake?

```bash
make lake-read | grep "Total size"
```

## Troubleshooting

### No data in data lake?

1. Check CDC is registered: `curl http://localhost:8083/connectors`
2. Check Kafka has messages: `make kafka-topics`
3. Check consumer is running: `docker ps | grep datalake`
4. Check consumer logs: `docker logs cdc-datalake`

### Consumer writes then exits?

The consumer buffers 100 records before writing. If you've generated < 100 records:
- Wait for more data
- Or restart the container to force a flush: `docker restart cdc-datalake`

### Can't read parquet files?

The `make lake-read` command uses PyArrow to read files. If it fails:
1. Check container is running: `docker ps | grep datalake`
2. Rebuild container: `docker-compose build datalake`
3. Check files exist: `make lake-tree`

## Performance Monitoring

Monitor throughput:

```bash
# MySQL inserts per second
docker logs cdc-faker | grep "Stream"

# Kafka events per second
docker exec cdc-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group datalake-consumer

# Data lake writes per second
docker logs cdc-datalake | grep "Wrote" | tail -10
```

## Advanced: Direct File Access

Want to process the parquet files yourself?

```python
import pyarrow.parquet as pq

# Read a specific file
table = pq.read_table('/data/lake/sensor_readings/.../data_*.parquet')
df = table.to_pandas()
print(df.describe())
```

Or mount the volume locally:

```bash
docker run --rm -v cdc-example_datalake-data:/data -v $(pwd):/out \
  alpine sh -c "tar czf /out/datalake-backup.tar.gz /data/lake"
```

Then extract and analyze with your favorite tools (DuckDB, Spark, pandas, etc.)!
