import pandas as pd
import os
import sys

FILE_PATH = r"C:\P04\data\processed\test\march\march_replay.csv"
CHUNK_SIZE = 100_000

EXPECTED_ROWS = 4_122_933
EXPECTED_COLUMNS = [
    "pickup_datetime",
    "dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_duration_seconds",
    "trip_distance"
]

print("=" * 65)
print("P04 - FINAL MARCH REPLAY DATASET VALIDATION")
print("=" * 65)

if not os.path.exists(FILE_PATH):
    print("ERROR: Replay CSV not found.")
    sys.exit(1)

print(f"File: {FILE_PATH}")
print(f"Size: {os.path.getsize(FILE_PATH):,} bytes")

total_rows = 0
invalid_rows = 0
chronological = True
previous_last_timestamp = None

first_timestamp = None
last_timestamp = None

try:
    for chunk_number, chunk in enumerate(
        pd.read_csv(FILE_PATH, chunksize=CHUNK_SIZE), start=1
    ):
        # 1. Schema validation
        if list(chunk.columns) != EXPECTED_COLUMNS:
            print("ERROR: Invalid CSV schema.")
            print("Actual columns:", list(chunk.columns))
            sys.exit(1)

        # 2. Parse timestamps
        pickup = pd.to_datetime(chunk["pickup_datetime"], errors="coerce")
        dropoff = pd.to_datetime(chunk["dropoff_datetime"], errors="coerce")

        # 3. Validate timestamps
        invalid_time = pickup.isna() | dropoff.isna()

        # 4. Validate March pickup boundaries
        march_start = pd.Timestamp("2025-03-01")
        april_start = pd.Timestamp("2025-04-01")

        outside_march = (pickup < march_start) | (pickup >= april_start)

        # 5. Validate duration
        duration = pd.to_numeric(
            chunk["trip_duration_seconds"], errors="coerce"
        )

        invalid_duration = (
            duration.isna()
            | (duration <= 0)
            | (duration > 86400)
        )

        # 6. Validate location IDs
        pu = pd.to_numeric(chunk["PULocationID"], errors="coerce")
        do = pd.to_numeric(chunk["DOLocationID"], errors="coerce")

        invalid_location = (
            pu.isna()
            | do.isna()
            | (pu <= 0)
            | (do <= 0)
        )

        # 7. Validate trip distance
        distance = pd.to_numeric(
            chunk["trip_distance"], errors="coerce"
        )

        invalid_distance = (
            distance.isna()
            | (distance < 0)
        )

        invalid = (
            invalid_time
            | outside_march
            | invalid_duration
            | invalid_location
            | invalid_distance
        )

        invalid_rows += int(invalid.sum())
        total_rows += len(chunk)

        # 8. Chronological order validation
        if len(pickup) > 0:
            current_first = pickup.iloc[0]
            current_last = pickup.iloc[-1]

            if first_timestamp is None:
                first_timestamp = current_first

            # Check boundary between previous chunk and current chunk
            if (
                previous_last_timestamp is not None
                and current_first < previous_last_timestamp
            ):
                chronological = False

            # Check chronology within the current chunk
            if not pickup.is_monotonic_increasing:
                chronological = False

            previous_last_timestamp = current_last
            last_timestamp = current_last

        print(
            f"Chunk {chunk_number} | Rows: {len(chunk):,} "
            f"| Total: {total_rows:,} "
            f"| Invalid: {invalid_rows:,}"
        )

except Exception as e:
    print("\nVALIDATION ERROR:", str(e))
    sys.exit(1)

print("\n" + "=" * 65)
print("FINAL VALIDATION RESULTS")
print("=" * 65)

print(f"Total rows: {total_rows:,}")
print(f"Expected rows: {EXPECTED_ROWS:,}")
print(f"Invalid rows: {invalid_rows:,}")
print(f"Chronological: {chronological}")
print(f"First pickup: {first_timestamp}")
print(f"Last pickup: {last_timestamp}")

schema_ok = True
row_count_ok = total_rows == EXPECTED_ROWS
quality_ok = invalid_rows == 0
chronology_ok = chronological

print("\n" + "=" * 65)

if schema_ok and row_count_ok and quality_ok and chronology_ok:
    print("RESULT: DATASET FULLY VALIDATED")
    print("READY FOR KAFKA REPLAY")
else:
    print("RESULT: VALIDATION FAILED")
    print("DO NOT START KAFKA PRODUCER")

    if not row_count_ok:
        print("- Row count mismatch")

    if not quality_ok:
        print("- Invalid records found")

    if not chronology_ok:
        print("- Chronological order violation")

print("=" * 65)