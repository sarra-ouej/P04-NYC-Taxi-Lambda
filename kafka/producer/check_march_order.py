
import pyarrow.parquet as pq
import pandas as pd

FILE = r"C:\P04\data\raw\test\march\yellow_tripdata_2025-03.parquet"
BATCH_SIZE = 100_000

START = pd.Timestamp("2025-03-01")
END = pd.Timestamp("2025-04-01")

pf = pq.ParquetFile(FILE)

previous_timestamp = None
first_timestamp = None
last_timestamp = None

total_march = 0
inversions = 0
max_inversion_seconds = 0

print("Checking chronological order...")
print("=" * 60)

for batch in pf.iter_batches(
    batch_size=BATCH_SIZE,
    columns=["tpep_pickup_datetime"]
):

    df = batch.to_pandas()

    timestamps = pd.to_datetime(
        df["tpep_pickup_datetime"],
        errors="coerce"
    )

    timestamps = timestamps[
        timestamps.ge(START) & timestamps.lt(END)
    ]

    if timestamps.empty:
        continue

    total_march += len(timestamps)

    if first_timestamp is None:
        first_timestamp = timestamps.iloc[0]

    if previous_timestamp is not None:
        inversions_here = timestamps.lt(previous_timestamp)
        inversions += int(inversions_here.sum())

        if inversions_here.any():
            differences = (
                previous_timestamp - timestamps[inversions_here]
            ).dt.total_seconds()

            max_inversion_seconds = max(
                max_inversion_seconds,
                differences.max()
            )

    # Vérification de l'ordre à l'intérieur du batch
    internal_inversions = timestamps.diff().dt.total_seconds().lt(0)
    inversions += int(internal_inversions.sum())

    if internal_inversions.any():
        inversion_seconds = (
            timestamps.shift(1) - timestamps
        ).dt.total_seconds()

        max_inversion_seconds = max(
            max_inversion_seconds,
            inversion_seconds[internal_inversions].max()
        )

    previous_timestamp = timestamps.iloc[-1]
    last_timestamp = timestamps.iloc[-1]

print("\nRESULTS")
print("=" * 60)
print(f"March records checked : {total_march:,}")
print(f"First pickup         : {first_timestamp}")
print(f"Last pickup         : {last_timestamp}")
print(f"Chronological inversions : {inversions:,}")
print(f"Maximum inversion (seconds): {max_inversion_seconds}")
print("=" * 60)

if inversions == 0:
    print("RESULT: DATA IS CHRONOLOGICALLY ORDERED")
else:
    print("RESULT: DATA IS NOT CHRONOLOGICALLY ORDERED")
    print("A chronological sorting/replay strategy is required.")
