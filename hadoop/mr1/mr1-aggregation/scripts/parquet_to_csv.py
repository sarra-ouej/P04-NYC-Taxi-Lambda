import argparse
import csv
from pathlib import Path

import pyarrow.parquet as pq


# Colonnes nécessaires pour MR1 uniquement
REQUIRED_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "trip_distance",
]

BATCH_SIZE = 100_000


def format_timestamp(value):
    if value is None:
        return ""

    return value.isoformat(sep="T", timespec="microseconds")


def convert_parquet_to_csv(input_path, output_path):
    input_path = Path(input_path)
    output_path = Path(output_path)

    if not input_path.exists():
        raise FileNotFoundError(f"Fichier Parquet introuvable : {input_path}")

    output_path.parent.mkdir(parents=True, exist_ok=True)

    parquet_file = pq.ParquetFile(input_path)

    total_rows = 0

    print(f"Source : {input_path}")
    print(f"Destination : {output_path}")
    print(f"Batch size : {BATCH_SIZE}")
    print("Conversion en cours...")

    with output_path.open(
        mode="w",
        encoding="utf-8",
        newline=""
    ) as csv_file:

        writer = csv.writer(csv_file)

        for batch in parquet_file.iter_batches(
            batch_size=BATCH_SIZE,
            columns=REQUIRED_COLUMNS
        ):

            columns = [
                batch.column(i)
                for i in range(len(REQUIRED_COLUMNS))
            ]

            for row_index in range(batch.num_rows):

                pickup = columns[0][row_index].as_py()
                dropoff = columns[1][row_index].as_py()
                pu_location = columns[2][row_index].as_py()
                distance = columns[3][row_index].as_py()

                writer.writerow([
                    format_timestamp(pickup),
                    format_timestamp(dropoff),
                    pu_location,
                    distance
                ])

            total_rows += batch.num_rows

            print(f"Lignes converties : {total_rows:,}")

    print("\nConversion terminée avec succès.")
    print(f"Total lignes : {total_rows:,}")
    print(f"Fichier CSV : {output_path}")


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Convertisseur Parquet vers CSV pour MR1"
    )

    parser.add_argument(
        "--input",
        required=True,
        help="Chemin du fichier Parquet source"
    )

    parser.add_argument(
        "--output",
        required=True,
        help="Chemin du fichier CSV de destination"
    )

    args = parser.parse_args()

    convert_parquet_to_csv(
        args.input,
        args.output
    )