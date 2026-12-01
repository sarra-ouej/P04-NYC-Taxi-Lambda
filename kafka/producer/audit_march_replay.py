
import pyarrow.parquet as pq
import pandas as pd
import numpy as np

FILE = r"C:\P04\data\raw\test\march\yellow_tripdata_2025-03.parquet"

MARCH_START = pd.Timestamp("2025-03-01")
APRIL_START = pd.Timestamp("2025-04-01")
MAX_DURATION_SECONDS = 24 * 60 * 60

BATCH_SIZE = 100_000

pf = pq.ParquetFile(FILE)

total_rows = 0
march_rows = 0
outside_period = 0

invalid_dropoff_null = 0
invalid_dropoff_before_pickup = 0
invalid_duration = 0
invalid_location = 0
invalid_distance = 0
invalid_union = 0

valid_rows = 0

print("Starting March Replay Audit...")
print("=" * 60)

for batch in pf.iter_batches(
    batch_size=BATCH_SIZE,
    columns=[
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "trip_distance"
    ]
):

    df = batch.to_pandas()

    total_rows += len(df)

    pickup = pd.to_datetime(
        df["tpep_pickup_datetime"],
        errors="coerce"
    )

    dropoff = pd.to_datetime(
        df["tpep_dropoff_datetime"],
        errors="coerce"
    )

    # Strict March period
    in_march = (
        pickup.ge(MARCH_START)
        & pickup.lt(APRIL_START)
    )

    outside_period += int((~in_march).sum())

    df = df.loc[in_march].copy()
    pickup = pickup.loc[in_march]
    dropoff = dropoff.loc[in_march]

    march_rows += len(df)

    if len(df) == 0:
        continue

    # Validation rules
    dropoff_null = dropoff.isna()

    dropoff_invalid_order = (
        dropoff.notna()
        & pickup.notna()
        & dropoff.le(pickup)
    )

    duration_seconds = (
        (dropoff - pickup).dt.total_seconds()
    )

    duration_invalid = (
        duration_seconds.isna()
        | duration_seconds.le(0)
        | duration_seconds.gt(MAX_DURATION_SECONDS)
    )

    location_invalid = (
        df["PULocationID"].isna()
        | df["PULocationID"].le(0)
    )

    distance_invalid = (
        df["trip_distance"].isna()
        | ~np.isfinite(df["trip_distance"])
        | df["trip_distance"].lt(0)
    )

    # Individual counters (can overlap)
    invalid_dropoff_null += int(dropoff_null.sum())
    invalid_dropoff_before_pickup += int(dropoff_invalid_order.sum())
    invalid_duration += int(duration_invalid.sum())
    invalid_location += int(location_invalid.sum())
    invalid_distance += int(distance_invalid.sum())

    # Distinct rejected rows (union of invalid criteria)
    invalid_mask = (
        dropoff_null
        | dropoff_invalid_order
        | duration_invalid
        | location_invalid
        | distance_invalid
    )

    invalid_union += int(invalid_mask.sum())
    valid_rows += int((~invalid_mask).sum())

print("\nAUDIT RESULTS")
print("=" * 60)

print(f"Total Parquet rows           : {total_rows:,}")
print(f"Outside March                : {outside_period:,}")
print(f"March pickup rows            : {march_rows:,}")
print("-" * 60)
print(f"Dropoff NULL                : {invalid_dropoff_null:,}")
print(f"Dropoff <= Pickup           : {invalid_dropoff_before_pickup:,}")
print(f"Invalid duration             : {invalid_duration:,}")
print(f"Invalid PULocationID         : {invalid_location:,}")
print(f"Invalid trip_distance       : {invalid_distance:,}")
print("-" * 60)
print(f"Distinct rejected rows        : {invalid_union:,}")
print(f"VALID REPLAY ROWS           : {valid_rows:,}")
print("=" * 60)

assert total_rows == outside_period + march_rows
assert march_rows == invalid_union + valid_rows

print("\nAUDIT COMPLETED SUCCESSFULLY")
