
import pyarrow.parquet as pq
import pandas as pd
import numpy as np
import heapq
import os
import tempfile
import csv

SOURCE = r"C:\P04\data\raw\test\march\yellow_tripdata_2025-03.parquet"
OUTPUT = r"C:\P04\data\processed\test\march\march_replay.csv"

START = pd.Timestamp("2025-03-01")
END = pd.Timestamp("2025-04-01")
MAX_DURATION = 24 * 60 * 60

BATCH_SIZE = 100_000

COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_distance"
]

OUTPUT_COLUMNS = [
    "pickup_datetime",
    "dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_duration_seconds",
    "trip_distance"
]

os.makedirs(os.path.dirname(OUTPUT), exist_ok=True)

temporary_dir = tempfile.mkdtemp(prefix="p04_march_sort_")
temporary_files = []

valid_total = 0
temp_file_id = 0

print("Preparing chronological March replay dataset...")
print("=" * 60)

pf = pq.ParquetFile(SOURCE)

# --------------------------------------------------
# PHASE 1: FILTER + VALIDATE + SORT LOCAL CHUNKS
# --------------------------------------------------

for batch in pf.iter_batches(
    batch_size=BATCH_SIZE,
    columns=COLUMNS
):

    df = batch.to_pandas()

    pickup = pd.to_datetime(
        df["tpep_pickup_datetime"],
        errors="coerce"
    )

    dropoff = pd.to_datetime(
        df["tpep_dropoff_datetime"],
        errors="coerce"
    )

    # Strict March period
    in_march = pickup.ge(START) & pickup.lt(END)

    df = df.loc[in_march].copy()
    pickup = pickup.loc[in_march]
    dropoff = dropoff.loc[in_march

    ]

    if df.empty:
        continue

    duration = (dropoff - pickup).dt.total_seconds()

    # Same validation policy as MR1
    valid = (
        dropoff.notna()
        & dropoff.gt(pickup)
        & duration.gt(0)
        & duration.le(MAX_DURATION)
        & df["PULocationID"].notna()
        & df["PULocationID"].gt(0)
        & df["trip_distance"].notna()
        & np.isfinite(df["trip_distance"])
        & df["trip_distance"].ge(0)
    )

    df = df.loc[valid].copy()
    pickup = pickup.loc[valid]
    dropoff = dropoff.loc[valid]
    duration = duration.loc[valid]

    if df.empty:
        continue

    # Replay event schema
    replay = pd.DataFrame({
        "pickup_datetime": pickup,
        "dropoff_datetime": dropoff,
        "PULocationID": df["PULocationID"].astype("int32"),
        "DOLocationID": df["DOLocationID"],
        "trip_duration_seconds": duration.astype("int64"),
        "trip_distance": df["trip_distance"].astype("float64")
    })

    # Preserve precision and stable sorting
    replay.sort_values(
        "pickup_datetime",
        kind="mergesort",
        inplace=True
    )

    temp_path = os.path.join(
        temporary_dir,
        f"chunk_{temp_file_id:05d}.csv"
    )

    replay.to_csv(
        temp_path,
        index=False,
        date_format="%Y-%m-%dT%H:%M:%S.%f"
    )

    temporary_files.append(temp_path)

    valid_total += len(replay)
    temp_file_id += 1

    print(
        f"Chunk {temp_file_id} | "
        f"rows: {len(replay):,} | "
        f"running total: {valid_total:,}"
    )

print("\nChunks created:", len(temporary_files))
print("Valid rows:", f"{valid_total:,}")

# --------------------------------------------------
# PHASE 2: EXTERNAL MERGE
# Using csv.reader / csv.writer
# --------------------------------------------------

print("\nStarting external merge...")

readers = []
heap = []

def read_next(reader):
    try:
        return next(reader)
    except StopIteration:
        return None

# Open sorted chunk readers
for file_id, path in enumerate(temporary_files):

    file_handle = open(
        path,
        "r",
        encoding="utf-8",
        newline=""
    )

    reader = csv.reader(file_handle)

    # Skip header
    next(reader, None)

    readers.append((file_handle, reader))

    first_row = read_next(reader)

    if first_row is not None:

        timestamp = pd.Timestamp(first_row[0])

        heapq.heappush(
            heap,
            (timestamp, file_id, first_row)
        )

written = 0

with open(
    OUTPUT,
    "w",
    encoding="utf-8",
    newline=""
) as output_file:

    writer = csv.writer(output_file)

    writer.writerow(OUTPUT_COLUMNS)

    while heap:

        timestamp, file_id, row = heapq.heappop(heap)

        writer.writerow(row)
        written += 1

        # Read next row from the same chunk
        next_row = read_next(readers[file_id][1])

        if next_row is not None:

            next_timestamp = pd.Timestamp(next_row[0])

            heapq.heappush(
                heap,
                (next_timestamp, file_id, next_row)
            )

# Close all temporary readers
for file_handle, reader in readers:
    file_handle.close()

# --------------------------------------------------
# PHASE 3: RESULT
# --------------------------------------------------

print("\n" + "=" * 60)
print("REPLAY DATASET CREATED")
print("Output:", OUTPUT)
print("Expected rows:", f"{valid_total:,}")
print("Written rows:", f"{written:,}")
print("=" * 60)

if written != valid_total:
    raise RuntimeError(
        f"Row count mismatch! Expected {valid_total}, "
        f"written {written}"
    )

# --------------------------------------------------
# PHASE 4: CLEANUP
# --------------------------------------------------

for path in temporary_files:
    os.remove(path)

os.rmdir(temporary_dir)

print("Temporary files cleaned.")
print("PREPARATION COMPLETED SUCCESSFULLY.")
