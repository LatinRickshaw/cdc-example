#!/usr/bin/env python3
"""
Show database statistics (non-interactive)
"""

import sys
from sensor_faker import SensorDataGenerator

def main():
    """Show current database statistics"""
    generator = SensorDataGenerator()

    if not generator.connect():
        print("✗ Failed to connect to database. Exiting.")
        sys.exit(1)

    try:
        generator.show_stats()

    except Exception as e:
        print(f"\n✗ Failed to get stats: {e}")
        sys.exit(1)

    finally:
        if generator.connection:
            generator.connection.close()


if __name__ == '__main__':
    main()
