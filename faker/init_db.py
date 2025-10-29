#!/usr/bin/env python3
"""
Database initialization script (non-interactive)
"""

import sys
from sensor_faker import SensorDataGenerator

def main():
    """Initialize database schema and generate devices"""
    generator = SensorDataGenerator()

    print("""
╔═══════════════════════════════════════════════════╗
║   IoT Sensor Data Generator - Initialization      ║
╚═══════════════════════════════════════════════════╝
    """)

    if not generator.connect():
        print("✗ Failed to connect to database. Exiting.")
        sys.exit(1)

    try:
        generator.create_schema()
        generator.generate_devices(10)
        print("\n✓ Database initialization complete!")
        print("✓ Schema created")
        print("✓ 10 devices generated")
        print("\nYou can now:")
        print("  - Run 'make register-cdc' to set up CDC")
        print("  - Run 'make faker-cli' to start generating data")

    except Exception as e:
        print(f"\n✗ Initialization failed: {e}")
        sys.exit(1)

    finally:
        if generator.connection:
            generator.connection.close()


if __name__ == '__main__':
    main()
