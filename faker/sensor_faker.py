#!/usr/bin/env python3
"""
IoT Sensor Data Generator
Generates fake IoT sensor data and inserts it into MySQL database
"""

import os
import sys
import time
import random
from datetime import datetime
from threading import Thread
import pymysql
from faker import Faker

# Database configuration
DB_CONFIG = {
    'host': os.getenv('DB_HOST', 'localhost'),
    'port': int(os.getenv('DB_PORT', 3306)),
    'user': os.getenv('DB_USER', 'iot_user'),
    'password': os.getenv('DB_PASSWORD', 'iot_pass'),
    'database': os.getenv('DB_NAME', 'iot_sensors'),
}

fake = Faker()

# Sensor types and their data generation
SENSOR_TYPES = {
    'temperature': {'min': -40, 'max': 125, 'unit': 'C'},
    'humidity': {'min': 0, 'max': 100, 'unit': '%'},
    'pressure': {'min': 300, 'max': 1100, 'unit': 'hPa'},
    'light': {'min': 0, 'max': 10000, 'unit': 'lux'},
    'motion': {'min': 0, 'max': 1, 'unit': 'bool'},
}


class SensorDataGenerator:
    def __init__(self):
        self.connection = None
        self.running = False
        self.threads = []

    def connect(self):
        """Connect to MySQL database with retry logic"""
        max_retries = 10
        retry_delay = 5

        for attempt in range(max_retries):
            try:
                print(f"Attempting to connect to database (attempt {attempt + 1}/{max_retries})...")
                self.connection = pymysql.connect(**DB_CONFIG)
                print("✓ Connected to database successfully")
                return True
            except pymysql.Error as e:
                print(f"✗ Connection failed: {e}")
                if attempt < max_retries - 1:
                    print(f"Retrying in {retry_delay} seconds...")
                    time.sleep(retry_delay)
                else:
                    print("Failed to connect to database after all retries")
                    return False

    def create_schema(self):
        """Create database schema"""
        print("\nCreating database schema...")

        try:
            with self.connection.cursor() as cursor:
                # Create devices table
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS devices (
                        device_id VARCHAR(50) PRIMARY KEY,
                        device_name VARCHAR(100),
                        location VARCHAR(100),
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                """)

                # Create sensor_readings table
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS sensor_readings (
                        id BIGINT AUTO_INCREMENT PRIMARY KEY,
                        device_id VARCHAR(50),
                        sensor_type VARCHAR(50),
                        value DECIMAL(10, 2),
                        unit VARCHAR(20),
                        timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        FOREIGN KEY (device_id) REFERENCES devices(device_id),
                        INDEX idx_device_timestamp (device_id, timestamp),
                        INDEX idx_sensor_type (sensor_type)
                    )
                """)

                self.connection.commit()
                print("✓ Schema created successfully")

        except pymysql.Error as e:
            print(f"✗ Error creating schema: {e}")
            raise

    def generate_devices(self, count=10):
        """Generate fake device records"""
        print(f"\nGenerating {count} devices...")

        try:
            with self.connection.cursor() as cursor:
                for i in range(count):
                    device_id = f"IOT-{fake.uuid4()[:8].upper()}"
                    device_name = f"Sensor_{fake.word().capitalize()}_{i+1}"
                    location = f"{fake.city()}, {fake.country()}"

                    cursor.execute("""
                        INSERT IGNORE INTO devices (device_id, device_name, location)
                        VALUES (%s, %s, %s)
                    """, (device_id, device_name, location))

                self.connection.commit()
                print(f"✓ Generated {count} devices")

        except pymysql.Error as e:
            print(f"✗ Error generating devices: {e}")
            raise

    def get_device_ids(self):
        """Get all device IDs from database"""
        with self.connection.cursor() as cursor:
            cursor.execute("SELECT device_id FROM devices")
            return [row[0] for row in cursor.fetchall()]

    def generate_sensor_data(self, device_id, sensor_type, rate=1.0):
        """Generate sensor data for a specific device and sensor type"""
        sensor_config = SENSOR_TYPES[sensor_type]

        # Create a dedicated connection for this thread
        thread_connection = None
        try:
            thread_connection = pymysql.connect(**DB_CONFIG)
        except pymysql.Error as e:
            print(f"✗ Thread failed to connect to database: {e}")
            return

        while self.running:
            try:
                # Generate realistic sensor value
                if sensor_type == 'motion':
                    value = random.choice([0, 1])
                else:
                    value = round(random.uniform(sensor_config['min'], sensor_config['max']), 2)

                with thread_connection.cursor() as cursor:
                    cursor.execute("""
                        INSERT INTO sensor_readings (device_id, sensor_type, value, unit)
                        VALUES (%s, %s, %s, %s)
                    """, (device_id, sensor_type, value, sensor_config['unit']))
                    thread_connection.commit()

                # Wait based on rate (readings per second)
                time.sleep(1.0 / rate)

            except pymysql.Error as e:
                print(f"✗ Error inserting sensor data: {e}")
                time.sleep(1)
                # Try to reconnect if connection is lost
                try:
                    thread_connection.ping(reconnect=True)
                except:
                    try:
                        thread_connection = pymysql.connect(**DB_CONFIG)
                    except:
                        pass

        # Clean up thread connection
        if thread_connection:
            thread_connection.close()

    def start_generation(self, num_streams=5, rate=2.0):
        """Start generating sensor data in parallel streams"""
        print(f"\nStarting {num_streams} parallel data streams at {rate} readings/sec each...")
        print(f"Total throughput: {num_streams * rate} readings/sec")

        self.running = True
        device_ids = self.get_device_ids()

        if not device_ids:
            print("✗ No devices found. Please generate devices first.")
            return

        # Create threads for parallel data generation
        for i in range(num_streams):
            device_id = random.choice(device_ids)
            sensor_type = random.choice(list(SENSOR_TYPES.keys()))

            thread = Thread(
                target=self.generate_sensor_data,
                args=(device_id, sensor_type, rate),
                daemon=True
            )
            thread.start()
            self.threads.append(thread)
            print(f"✓ Stream {i+1}: {device_id} -> {sensor_type}")

        print("\n✓ Data generation started. Press Ctrl+C to stop.")

    def stop_generation(self):
        """Stop all data generation threads"""
        print("\nStopping data generation...")
        self.running = False
        for thread in self.threads:
            thread.join(timeout=2)
        self.threads = []
        print("✓ Data generation stopped")

    def show_stats(self):
        """Show current database statistics"""
        try:
            with self.connection.cursor() as cursor:
                cursor.execute("SELECT COUNT(*) FROM devices")
                device_count = cursor.fetchone()[0]

                cursor.execute("SELECT COUNT(*) FROM sensor_readings")
                reading_count = cursor.fetchone()[0]

                cursor.execute("""
                    SELECT sensor_type, COUNT(*) as count
                    FROM sensor_readings
                    GROUP BY sensor_type
                """)
                sensor_stats = cursor.fetchall()

                print("\n" + "="*50)
                print("DATABASE STATISTICS")
                print("="*50)
                print(f"Devices: {device_count}")
                print(f"Total Readings: {reading_count}")
                print("\nReadings by Sensor Type:")
                for sensor_type, count in sensor_stats:
                    print(f"  {sensor_type}: {count}")
                print("="*50 + "\n")

        except pymysql.Error as e:
            print(f"✗ Error fetching stats: {e}")


def print_help():
    """Print CLI help"""
    print("""
IoT Sensor Data Generator - CLI Commands
=========================================

Commands:
  init              - Initialize database schema and generate devices
  start [streams]   - Start generating data (default: 5 streams)
  stats             - Show database statistics
  help              - Show this help message
  exit              - Exit the program

Examples:
  init              - Set up database with 10 devices
  start 10          - Start 10 parallel data streams
  stats             - View current statistics
    """)


def main():
    """Main CLI loop"""
    generator = SensorDataGenerator()

    print("""
╔═══════════════════════════════════════════════════╗
║   IoT Sensor Data Generator - CDC Demo            ║
╚═══════════════════════════════════════════════════╝
    """)

    if not generator.connect():
        print("✗ Failed to connect to database. Exiting.")
        sys.exit(1)

    print_help()

    try:
        while True:
            command = input("\n> ").strip().lower().split()

            if not command:
                continue

            cmd = command[0]

            if cmd == 'init':
                generator.create_schema()
                generator.generate_devices(10)
                print("✓ Initialization complete")

            elif cmd == 'start':
                streams = int(command[1]) if len(command) > 1 else 5
                generator.start_generation(num_streams=streams, rate=2.0)

                # Keep running until Ctrl+C
                try:
                    while True:
                        time.sleep(1)
                except KeyboardInterrupt:
                    generator.stop_generation()

            elif cmd == 'stats':
                generator.show_stats()

            elif cmd == 'help':
                print_help()

            elif cmd in ['exit', 'quit']:
                print("Goodbye!")
                break

            else:
                print(f"Unknown command: {cmd}. Type 'help' for available commands.")

    except KeyboardInterrupt:
        print("\n\nInterrupted by user")

    finally:
        if generator.running:
            generator.stop_generation()
        if generator.connection:
            generator.connection.close()


if __name__ == '__main__':
    main()
