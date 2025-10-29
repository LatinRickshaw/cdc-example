# Troubleshooting Guide

## Common Issues and Solutions

### Issue 1: "Packet sequence number wrong" and "Lost connection" errors

**Symptoms:**
```
✗ Error inserting sensor data: Packet sequence number wrong - got 1 expected 2
✗ Error inserting sensor data: (2013, 'Lost connection to MySQL server during query')
✗ Error inserting sensor data: (0, '')
```

**Root Cause:**
Multiple threads were sharing a single MySQL connection, causing race conditions when multiple threads tried to use the connection simultaneously. MySQL connections are not thread-safe.

**Solution:**
Each thread now creates its own dedicated MySQL connection. The fix is in [faker/sensor_faker.py](faker/sensor_faker.py:130-174).

**Before (broken):**
```python
def generate_sensor_data(self, device_id, sensor_type, rate=1.0):
    # Using self.connection - shared across all threads!
    with self.connection.cursor() as cursor:
        cursor.execute(...)
        self.connection.commit()
```

**After (fixed):**
```python
def generate_sensor_data(self, device_id, sensor_type, rate=1.0):
    # Each thread gets its own connection
    thread_connection = pymysql.connect(**DB_CONFIG)

    while self.running:
        with thread_connection.cursor() as cursor:
            cursor.execute(...)
            thread_connection.commit()

    thread_connection.close()
```

### Issue 2: "EOF when reading a line" during make init-faker

**Symptoms:**
```
> Traceback (most recent call last):
  File "/app/sensor_faker.py", line 309, in main
    command = input("\n> ").strip().lower().split()
EOFError: EOF when reading a line
```

**Root Cause:**
The Makefile was trying to pipe input to an interactive CLI, but after executing the command, the CLI would try to read another line and hit EOF.

**Solution:**
Created separate non-interactive scripts:
- [faker/init_db.py](faker/init_db.py) - Initialize database
- [faker/show_stats.py](faker/show_stats.py) - Show statistics

### Issue 3: Services not starting properly

**Symptoms:**
- Containers exit immediately
- Connection refused errors
- Services not available

**Solution:**
```bash
# Check service status
docker-compose ps

# Check logs for specific service
docker logs cdc-mysql
docker logs cdc-kafka
docker logs cdc-debezium

# Restart all services
make down
make up
```

Wait 30-60 seconds after `make up` for Kafka and Debezium to fully initialize.

### Issue 4: CDC connector not capturing changes

**Symptoms:**
- Data in MySQL but nothing in Kafka topics
- Empty data lake

**Diagnostics:**
```bash
# Check if connector is registered
curl http://localhost:8083/connectors

# Check connector status
curl http://localhost:8083/connectors/iot-sensor-connector/status

# Check Kafka topics
make kafka-topics

# View Debezium logs
docker logs cdc-debezium
```

**Solution:**
```bash
# Re-register the connector
make register-cdc

# Verify topics exist
make kafka-topics
# Should see: iot.iot_sensors.sensor_readings, iot.iot_sensors.devices
```

### Issue 5: No data in data lake

**Symptoms:**
- Kafka has data but parquet files not created
- Data lake consumer not writing files

**Diagnostics:**
```bash
# Check data lake consumer logs
docker logs cdc-datalake

# Check if files are being created
docker exec cdc-datalake ls -lR /data/lake/
```

**Solution:**
The consumer buffers 100 records before writing. If you've generated fewer records, they're still in the buffer. Either:
1. Generate more data (>100 records)
2. Stop the container (triggers flush)

### Issue 6: MySQL max_connections exceeded

**Symptoms:**
```
✗ Error: (1040, 'Too many connections')
```

**Solution:**
This can happen if you start many parallel streams. The default config supports ~150 connections.

**Fix:**
Add to [mysql/conf.d/mysql.cnf](mysql/conf.d/mysql.cnf):
```ini
[mysqld]
max_connections = 500
```

Then restart:
```bash
make down
make up
```

## Performance Tips

### Optimal number of parallel streams

- **Low volume**: 5 streams = ~10 records/sec
- **Medium volume**: 10 streams = ~20 records/sec
- **High volume**: 20 streams = ~40 records/sec
- **Very high volume**: 50+ streams = 100+ records/sec

Note: Each stream uses one MySQL connection.

### Buffer tuning

In [datalake/lake_consumer.py](datalake/lake_consumer.py), adjust:
```python
self.buffer_size = 100  # Records per parquet file
```

- Smaller (10-50): More files, faster writes, more I/O
- Larger (500-1000): Fewer files, better compression, more memory

## Testing Checklist

✅ All containers running: `docker-compose ps`
✅ Database initialized: `make stats` shows devices
✅ CDC registered: `curl http://localhost:8083/connectors`
✅ Data generation works: `make test-generate`
✅ Kafka has topics: `make kafka-topics`
✅ Data lake has files: `docker exec cdc-datalake ls -lR /data/lake/`

## Clean Slate

If everything is broken, start fresh:

```bash
# Nuclear option: delete everything
make clean

# Restart from scratch
make up
sleep 30
make init-faker
make register-cdc
make test-generate
make stats
```

## Getting Help

1. Check all container logs: `make logs`
2. Check specific service: `docker logs <container-name>`
3. Verify network: `docker network inspect cdc-example_cdc-network`
4. Check disk space: `docker system df`

## Known Limitations (Steel Thread)

This is a demonstration, not production-ready:

- No authentication or encryption
- No error recovery or retries (beyond basic reconnection)
- Single broker (no Kafka replication)
- No monitoring or alerting
- Limited resource management
- Simplified data lake (not full Iceberg)

For production, you would need proper:
- Security (TLS, authentication, authorization)
- High availability (replicated Kafka, MySQL cluster)
- Monitoring (Prometheus, Grafana)
- Error handling and dead letter queues
- Schema registry and validation
- Resource limits and auto-scaling
