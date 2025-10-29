#!/usr/bin/env python3
"""
Data Lake Consumer
Consumes CDC events from Kafka and writes to Iceberg-style partitioned data lake
"""

import os
import json
import time
from datetime import datetime
from pathlib import Path
from kafka import KafkaConsumer
import pyarrow as pa
import pyarrow.parquet as pq

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092').split(',')
LAKE_BASE_PATH = Path('/data/lake')
TOPICS = ['iot.iot_sensors.sensor_readings', 'iot.iot_sensors.devices']


class DataLakeWriter:
    def __init__(self, base_path):
        self.base_path = Path(base_path)
        self.base_path.mkdir(parents=True, exist_ok=True)
        self.buffer = {}
        self.buffer_size = 100  # Write to parquet every N records

    def get_partition_path(self, table_name, timestamp=None):
        """Generate Iceberg-style partition path"""
        if timestamp:
            # Handle different timestamp formats from Debezium
            if isinstance(timestamp, str):
                # Parse ISO timestamp string
                try:
                    from dateutil import parser
                    dt = parser.parse(timestamp)
                except:
                    dt = datetime.now()
            elif isinstance(timestamp, (int, float)):
                # Handle Unix timestamp (seconds or milliseconds)
                dt = datetime.fromtimestamp(timestamp / 1000.0) if timestamp > 1e10 else datetime.fromtimestamp(timestamp)
            else:
                dt = datetime.now()

            year = dt.strftime('%Y')
            month = dt.strftime('%m')
            day = dt.strftime('%d')
            hour = dt.strftime('%H')
            return self.base_path / table_name / f"year={year}" / f"month={month}" / f"day={day}" / f"hour={hour}"
        else:
            return self.base_path / table_name / "unpartitioned"

    def write_to_lake(self, table_name, records):
        """Write records to partitioned parquet files"""
        if not records:
            return

        # Group records by partition
        partitioned_records = {}
        for record in records:
            timestamp = record.get('timestamp') or record.get('created_at')
            partition_path = self.get_partition_path(table_name, timestamp)

            if partition_path not in partitioned_records:
                partitioned_records[partition_path] = []
            partitioned_records[partition_path].append(record)

        # Write each partition
        for partition_path, partition_records in partitioned_records.items():
            partition_path.mkdir(parents=True, exist_ok=True)

            # Generate unique filename
            timestamp_ms = int(time.time() * 1000)
            filename = f"data_{timestamp_ms}.parquet"
            file_path = partition_path / filename

            # Convert to PyArrow table and write
            try:
                table = pa.Table.from_pylist(partition_records)
                pq.write_table(table, file_path, compression='snappy')
                print(f"✓ Wrote {len(partition_records)} records to {file_path}")
            except Exception as e:
                print(f"✗ Error writing to {file_path}: {e}")

    def add_record(self, table_name, record):
        """Add record to buffer and flush if needed"""
        if table_name not in self.buffer:
            self.buffer[table_name] = []

        self.buffer[table_name].append(record)

        if len(self.buffer[table_name]) >= self.buffer_size:
            self.flush(table_name)

    def flush(self, table_name=None):
        """Flush buffer to disk"""
        if table_name:
            if table_name in self.buffer and self.buffer[table_name]:
                self.write_to_lake(table_name, self.buffer[table_name])
                self.buffer[table_name] = []
        else:
            # Flush all buffers
            for table in list(self.buffer.keys()):
                self.flush(table)


def decode_debezium_value(value):
    """Decode Debezium-encoded values (e.g., decimal bytes)"""
    if isinstance(value, str):
        # Check if it's base64 encoded (Debezium decimal format)
        try:
            import base64
            import struct
            decoded = base64.b64decode(value)
            # Try to interpret as big-endian integer and convert to decimal
            if len(decoded) <= 8:
                num = int.from_bytes(decoded, byteorder='big', signed=True)
                return num / 100.0  # Debezium scale=2
        except:
            pass
    return value


def process_cdc_event(event_data):
    """Extract relevant data from Debezium CDC event"""
    try:
        payload = event_data.get('payload', {})
        operation = payload.get('op')  # c=create, u=update, d=delete, r=read

        if operation in ['c', 'r', 'u']:  # Create, Read (snapshot), Update
            after = payload.get('after', {})
            # Decode special Debezium types
            if 'value' in after:
                after['value'] = decode_debezium_value(after['value'])
            return after
        elif operation == 'd':  # Delete
            before = payload.get('before', {})
            before['_deleted'] = True
            if 'value' in before:
                before['value'] = decode_debezium_value(before['value'])
            return before

        return None
    except Exception as e:
        print(f"✗ Error processing CDC event: {e}")
        return None


def main():
    """Main consumer loop"""
    print("""
╔═══════════════════════════════════════════════════╗
║   Data Lake Consumer - CDC Demo                   ║
╚═══════════════════════════════════════════════════╝
    """)

    print(f"Lake path: {LAKE_BASE_PATH}")
    print(f"Kafka servers: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Topics: {TOPICS}\n")

    # Initialize data lake writer
    lake_writer = DataLakeWriter(LAKE_BASE_PATH)

    # Wait for Kafka to be ready
    print("Waiting for Kafka to be ready...")
    max_retries = 30
    for attempt in range(max_retries):
        try:
            consumer = KafkaConsumer(
                *TOPICS,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                group_id='datalake-consumer',
                value_deserializer=lambda x: json.loads(x.decode('utf-8')) if x else None
                # No consumer_timeout_ms - run continuously
            )
            print("✓ Connected to Kafka")
            break
        except Exception as e:
            if attempt < max_retries - 1:
                print(f"Retrying... ({attempt + 1}/{max_retries})")
                time.sleep(5)
            else:
                print(f"✗ Failed to connect to Kafka: {e}")
                return

    print("\n✓ Consuming CDC events and writing to data lake...")
    print("Press Ctrl+C to stop.\n")

    stats = {'total_events': 0, 'total_records': 0}
    last_stats_time = time.time()

    try:
        for message in consumer:
            if message.value is None:
                continue

            stats['total_events'] += 1

            # Extract table name from topic
            # Topic format: iot.iot_sensors.table_name
            topic_parts = message.topic.split('.')
            table_name = topic_parts[-1] if len(topic_parts) > 0 else 'unknown'

            # Process CDC event
            record = process_cdc_event(message.value)

            if record:
                # Add to lake writer buffer
                lake_writer.add_record(table_name, record)
                stats['total_records'] += 1

            # Print stats every 10 seconds
            if time.time() - last_stats_time > 10:
                print(f"Stats: {stats['total_events']} events processed, {stats['total_records']} records written")
                last_stats_time = time.time()

    except KeyboardInterrupt:
        print("\n\nShutting down...")

    finally:
        # Flush any remaining records
        print("Flushing remaining records...")
        lake_writer.flush()

        # Close consumer
        consumer.close()

        print("\n" + "="*50)
        print("FINAL STATISTICS")
        print("="*50)
        print(f"Total events processed: {stats['total_events']}")
        print(f"Total records written: {stats['total_records']}")
        print("="*50)


if __name__ == '__main__':
    main()
