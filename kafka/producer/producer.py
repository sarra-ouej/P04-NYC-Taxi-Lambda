
"""
P04 - Kafka Producer / Replayer
NYC Taxi Yellow Trip Dataset - March 2025

Responsibilities:
- Stream CSV records
- Build JSON events
- Publish events to Kafka
- Support FAST and PACED replay modes
- Track delivery success and failures
"""
import argparse
import csv
import json
import logging
import sys
import time
from datetime import datetime
from threading import Lock

from kafka import KafkaProducer

import producer_config as config


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

logger = logging.getLogger("P04Producer")


# ============================================================
# DELIVERY STATISTICS
# ============================================================

class DeliveryStats:

    def __init__(self):
        self.submitted = 0
        self.acknowledged = 0
        self.failed = 0
        self.lock = Lock()

    def on_success(self, record_metadata):
        with self.lock:
            self.acknowledged += 1

    def on_error(self, exception):
        with self.lock:
            self.failed += 1

        logger.error("Kafka delivery failed: %s", exception)

    def snapshot(self):
        with self.lock:
            return {
                "submitted": self.submitted,
                "acknowledged": self.acknowledged,
                "failed": self.failed,
            }


# ============================================================
# PRODUCER CREATION
# ============================================================

def create_producer():

    logger.info("Connecting to Kafka: %s", config.BOOTSTRAP_SERVERS)

    producer = KafkaProducer(
        bootstrap_servers=config.BOOTSTRAP_SERVERS,
        acks=config.ACKS,
        retries=config.RETRIES,
        compression_type=config.COMPRESSION_TYPE,
        linger_ms=config.LINGER_MS,
        batch_size=config.BATCH_SIZE,
        key_serializer=lambda key: key.encode(config.ENCODING),
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode(config.ENCODING),
        max_block_ms=60000,
    )

    logger.info("Kafka Producer created successfully")

    return producer


# ============================================================
# EVENT CONSTRUCTION
# ============================================================

def build_event(row, event_id):

    return {
        "event_id": event_id,
        "pickup_datetime": row["pickup_datetime"],
        "dropoff_datetime": row["dropoff_datetime"],
        "PULocationID": int(row["PULocationID"]),
        "DOLocationID": int(row["DOLocationID"]),
        "trip_duration_seconds": int(
            row["trip_duration_seconds"]
        ),
        "trip_distance": float(row["trip_distance"]),
    }


# ============================================================
# PACED REPLAY
# ============================================================

def calculate_replay_delay(previous_pickup, current_pickup):

    if previous_pickup is None:
        return 0.0

    time_difference = (
        current_pickup - previous_pickup
    ).total_seconds()

    if time_difference < 0:
        raise ValueError(
            "Chronological order violation detected during replay"
        )

    if config.REPLAY_SPEED <= 0:
        raise ValueError("REPLAY_SPEED must be greater than zero")

    delay = time_difference / config.REPLAY_SPEED

    return min(
        delay,
        config.MAX_REPLAY_DELAY_SECONDS,
    )


# ============================================================
# CSV REPLAY
# ============================================================

def replay_csv(producer, stats, limit=None): 
    file_path = config.CSV_FILE_PATH
    replay_mode = config.REPLAY_MODE.upper()

    if replay_mode not in ("FAST", "PACED"):
        raise ValueError(
            "REPLAY_MODE must be FAST or PACED"
        )

    logger.info("=" * 60)
    logger.info("STARTING P04 MARCH REPLAY")
    logger.info("Mode: %s", replay_mode)
    logger.info("Speed: %s", config.REPLAY_SPEED)
    logger.info("Topic: %s", config.TOPIC_NAME)
    logger.info("=" * 60)

    event_id = 0
    previous_pickup = None
    replay_start = time.time()

    with open(
        file_path,
        mode="r",
        encoding="utf-8",
        newline="",
    ) as csv_file:

        reader = csv.DictReader(csv_file)

        required_columns = {
            "pickup_datetime",
            "dropoff_datetime",
            "PULocationID",
            "DOLocationID",
            "trip_duration_seconds",
            "trip_distance",
        }

        if not reader.fieldnames:
            raise ValueError("CSV file has no header")

        missing_columns = required_columns - set(reader.fieldnames)

        if missing_columns:
            raise ValueError(
                f"Missing CSV columns: {missing_columns}"
            )

        for row in reader:
            if limit is not None and event_id >= limit:
                break

            event_id += 1

            # ------------------------------------------------
            # EVENT TIME
            # ------------------------------------------------

            current_pickup = datetime.fromisoformat(
                row["pickup_datetime"]
            )

            # ------------------------------------------------
            # PACED MODE
            # ------------------------------------------------

            if replay_mode == "PACED":

                delay = calculate_replay_delay(
                    previous_pickup,
                    current_pickup,
                )

                if delay > 0:
                    time.sleep(delay)

            previous_pickup = current_pickup

            # ------------------------------------------------
            # BUILD EVENT
            # ------------------------------------------------

            event = build_event(row, event_id)

            # ------------------------------------------------
            # PARTITION KEY
            # ------------------------------------------------

            partition_key = str(
                event[config.PARTITION_KEY_FIELD]
            )

            # ------------------------------------------------
            # SEND TO KAFKA
            # ------------------------------------------------

            producer.send(
                config.TOPIC_NAME,
                key=partition_key,
                value=event,
            ).add_callback(
                stats.on_success
            ).add_errback(
                stats.on_error
            )

            stats.submitted += 1

            # ------------------------------------------------
            # PROGRESS
            # ------------------------------------------------

            if event_id % config.LOG_EVERY_N_EVENTS == 0:

                elapsed = time.time() - replay_start

                current_stats = stats.snapshot()

                logger.info(
                    "Progress | submitted=%s | acknowledged=%s "
                    "| failed=%s | elapsed=%.2fs",
                    current_stats["submitted"],
                    current_stats["acknowledged"],
                    current_stats["failed"],
                    elapsed,
                )

                # Apply backpressure and confirm pending deliveries.
                producer.flush()

    logger.info("CSV reading completed")
    logger.info("Waiting for pending Kafka messages...")

    producer.flush()

    elapsed = time.time() - replay_start

    logger.info("=" * 60)
    logger.info("REPLAY COMPLETED")
    logger.info("Elapsed time: %.2f seconds", elapsed)
    logger.info("=" * 60)


# ============================================================
# MAIN
# ============================================================

# ============================================================
# MAIN
# ============================================================

def main():
    parser = argparse.ArgumentParser(
        description="P04 Kafka Producer - March 2025 Replay"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of events to replay",
    )

    parser.add_argument(
        "--full",
        action="store_true",
        help="Explicitly allow replay of the entire CSV dataset",
    )

    args = parser.parse_args()

    # --------------------------------------------------------
    # SAFETY VALIDATION
    # --------------------------------------------------------

    if args.full and args.limit is not None:
        parser.error("--full and --limit cannot be used together")

    if args.limit is not None and args.limit <= 0:
        parser.error("--limit must be a positive integer")

    if args.limit is None and not args.full:
        parser.error(
            "Replay disabled by default. Use --limit N for testing "
            "or --full for the complete replay."
        )

    # --------------------------------------------------------
    # INITIALIZATION
    # --------------------------------------------------------

    producer = None
    stats = DeliveryStats()
    exit_code = 1

    # --------------------------------------------------------
    # EXECUTION
    # --------------------------------------------------------

    try:

        producer = create_producer()

        replay_csv(
            producer,
            stats,
            limit=args.limit,
        )

        exit_code = 0

    except KeyboardInterrupt:

        logger.warning("Replay interrupted by user")
        exit_code = 130

    except Exception as exception:

        logger.exception("Fatal Producer error: %s", exception)
        exit_code = 1

    # --------------------------------------------------------
    # CLEANUP
    # --------------------------------------------------------

    finally:

        if producer is not None:

            logger.info("Closing Kafka Producer")

            try:
                producer.flush()
                producer.close()

            except Exception:

                logger.exception(
                    "Error while closing Producer"
                )

                exit_code = 1

        # ----------------------------------------------------
        # FINAL DELIVERY STATISTICS
        # ----------------------------------------------------

        final_stats = stats.snapshot()

        logger.info("=" * 60)
        logger.info("FINAL DELIVERY STATISTICS")
        logger.info("Submitted:      %s", final_stats["submitted"])
        logger.info("Acknowledged:  %s", final_stats["acknowledged"])
        logger.info("Failed:         %s", final_stats["failed"])
        logger.info("=" * 60)

        # ----------------------------------------------------
        # DELIVERY VALIDATION
        # ----------------------------------------------------

        if final_stats["failed"] > 0:

            logger.error(
                "REPLAY FAILED: %s message(s) failed",
                final_stats["failed"],
            )

            exit_code = 1

        elif (
            final_stats["acknowledged"]
            != final_stats["submitted"]
        ):

            logger.error(
                "REPLAY FAILED: submitted and acknowledged "
                "counts do not match"
            )

            exit_code = 1

        elif exit_code == 0:

            logger.info(
                "REPLAY SUCCESS: all messages acknowledged"
            )

    return exit_code


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    sys.exit(main())