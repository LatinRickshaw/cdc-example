#!/usr/bin/env python3
"""
Data Lake Reader - Read and display parquet files
"""

import os
from pathlib import Path
import pyarrow.parquet as pq

LAKE_BASE_PATH = Path('/data/lake')


def read_lake_data():
    """Read and display data from the data lake"""

    if not LAKE_BASE_PATH.exists():
        print("❌ Data lake not found. Has data been generated yet?")
        return

    # Find all parquet files
    parquet_files = list(LAKE_BASE_PATH.rglob('*.parquet'))

    if not parquet_files:
        print("❌ No parquet files found in data lake.")
        print("   Make sure you've:")
        print("   1. Registered CDC connector: make register-cdc")
        print("   2. Generated data: make faker-cli -> start 10")
        print("   3. Waited for buffering (100 records) or generated more data")
        return

    print(f"✅ Found {len(parquet_files)} parquet file(s)\n")

    # Group by table
    tables = {}
    for file_path in parquet_files:
        # Extract table name from path
        parts = file_path.parts
        table_name = parts[3] if len(parts) > 3 else 'unknown'

        if table_name not in tables:
            tables[table_name] = []
        tables[table_name].append(file_path)

    # Read and display data from each table
    for table_name, files in tables.items():
        print("=" * 80)
        print(f"TABLE: {table_name}")
        print("=" * 80)

        total_rows = 0
        for i, file_path in enumerate(files[:3]):  # Show first 3 files per table
            try:
                # Read parquet file
                table = pq.read_table(file_path)
                num_rows = len(table)
                total_rows += num_rows

                print(f"\n📁 File: {file_path.relative_to(LAKE_BASE_PATH)}")
                print(f"   Rows: {num_rows}")
                print(f"   Columns: {', '.join(table.column_names)}")

                # Show partition info from path
                partition_info = []
                for part in file_path.parts:
                    if '=' in part:
                        partition_info.append(part)
                if partition_info:
                    print(f"   Partition: {' / '.join(partition_info)}")

                # Show sample data (first 5 rows)
                if num_rows > 0:
                    print(f"\n   📊 Sample Data (first {min(5, num_rows)} rows):")
                    df = table.to_pandas()
                    print(df.head(5).to_string(index=False).replace('\n', '\n      '))

            except Exception as e:
                print(f"\n❌ Error reading {file_path}: {e}")

        if len(files) > 3:
            remaining_rows = sum(len(pq.read_table(f)) for f in files[3:])
            total_rows += remaining_rows
            print(f"\n   ... and {len(files) - 3} more file(s) with {remaining_rows} rows")

        print(f"\n   📈 Total rows in {table_name}: {total_rows}")
        print()

    # Summary
    print("=" * 80)
    print("SUMMARY")
    print("=" * 80)
    print(f"Total tables: {len(tables)}")
    print(f"Total files: {len(parquet_files)}")

    total_size = sum(f.stat().st_size for f in parquet_files)
    size_mb = total_size / (1024 * 1024)
    print(f"Total size: {size_mb:.2f} MB")

    all_rows = sum(len(pq.read_table(f)) for f in parquet_files)
    print(f"Total records: {all_rows}")
    print("=" * 80)


if __name__ == '__main__':
    read_lake_data()
