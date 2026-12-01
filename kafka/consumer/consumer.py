
# ============================================================
# P04 KAFKA CONSUMER - ROBUST VERSION
# ============================================================

import json
import logging
import math
import signal
import sys
from collections import Counter
from datetime import datetime

from kafka import KafkaConsumer
from kafka.errors import KafkaError
from kafka.structs import TopicPartition, OffsetAndMetadata

import consumer_config as config

# STREAMING INTEGRATION GLOBALS
streaming_engine = None
state_store = None
active_run_id = None
alert_integration = None



# ============================================================
# LOGGING CONFIGURATION
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

logger = logging.getLogger("P04-Kafka-Consumer")


# ============================================================
# CONSUMER STATISTICS
# ============================================================

class ConsumerStats:

    def __init__(self):
        self.received = 0
        self.valid = 0
        self.invalid = 0
        self.errors = 0
        self.rejection_reasons = Counter()

    def snapshot(self):
        return {
            "received": self.received,
            "valid": self.valid,
            "invalid": self.invalid,
            "errors": self.errors,
        }

    def log_summary(self):

        logger.info("=" * 65)
        logger.info("CONSUMER FINAL STATISTICS")
        logger.info("Messages received : %d", self.received)
        logger.info("Valid messages   : %d", self.valid)
        logger.info("Invalid messages : %d", self.invalid)
        logger.info("Processing errors: %d", self.errors)

        if self.received > 0:

            validation_rate = (
                self.valid / self.received
            ) * 100

            logger.info(
                "Validation rate : %.2f%%",
                validation_rate,
            )

        if self.rejection_reasons:

            logger.info("REJECTION REASONS:")

            for reason, count in self.rejection_reasons.most_common():

                logger.info(
                    "  - %s : %d",
                    reason,
                    count,
                )

        logger.info("=" * 65)


# ============================================================
# GLOBAL STATE
# ============================================================

stats = ConsumerStats()
running = True


# ============================================================
# SHUTDOWN HANDLER
# ============================================================

def shutdown_handler(signum, frame):

    global running

    if running:

        logger.warning(
            "Shutdown signal received: %s",
            signum,
        )

        running = False


signal.signal(signal.SIGINT, shutdown_handler)
signal.signal(signal.SIGTERM, shutdown_handler)


# ============================================================
# VALIDATION HELPERS
# ============================================================

def is_valid_integer(value):

    return (
        isinstance(value, int)
        and not isinstance(value, bool)
    )


def is_valid_number(value):

    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


# ============================================================
# EVENT VALIDATION
# ============================================================

def validate_event(event):

    if not isinstance(event, dict):

        return False, "event_not_object"

    # --------------------------------------------------------
    # Required fields
    # --------------------------------------------------------

    missing_fields = [
        field
        for field in config.REQUIRED_FIELDS
        if field not in event
    ]

    if missing_fields:

        return False, "missing_fields"

    # --------------------------------------------------------
    # Event ID
    # --------------------------------------------------------

    event_id = event["event_id"]

    if not is_valid_integer(event_id):

        return False, "invalid_event_id_type"

    if event_id <= 0:

        return False, "invalid_event_id_value"

    # --------------------------------------------------------
    # Pickup / Dropoff location IDs
    # --------------------------------------------------------

    for field in ("PULocationID", "DOLocationID"):

        value = event[field]

        if not is_valid_integer(value):

            return False, f"invalid_{field}_type"

        if value <= 0:

            return False, f"invalid_{field}_value"

    # --------------------------------------------------------
    # Trip duration
    # --------------------------------------------------------

    duration = event["trip_duration_seconds"]

    if not is_valid_number(duration):

        return False, "invalid_duration_type_or_value"

    if duration <= 0:

        return False, "non_positive_duration"

    # --------------------------------------------------------
    # Trip distance
    # --------------------------------------------------------

    distance = event["trip_distance"]

    if not is_valid_number(distance):

        return False, "invalid_distance_type_or_value"

    if distance <= 0:

        return False, "non_positive_distance"

    # --------------------------------------------------------
    # Pickup datetime
    # --------------------------------------------------------

    pickup_value = event["pickup_datetime"]

    if not isinstance(pickup_value, str):

        return False, "pickup_datetime_not_string"

    try:

        pickup_datetime = datetime.fromisoformat(
            pickup_value
        )

    except ValueError:

        return False, "invalid_pickup_datetime"

    # --------------------------------------------------------
    # Dropoff datetime
    # --------------------------------------------------------

    dropoff_value = event["dropoff_datetime"]

    if not isinstance(dropoff_value, str):

        return False, "dropoff_datetime_not_string"

    try:

        dropoff_datetime = datetime.fromisoformat(
            dropoff_value
        )

    except ValueError:

        return False, "invalid_dropoff_datetime"

    # --------------------------------------------------------
    # Temporal consistency
    # --------------------------------------------------------

    try:

        calculated_duration = (
            dropoff_datetime - pickup_datetime
        ).total_seconds()

    except TypeError:

        return False, "incompatible_datetime_timezone"

    if calculated_duration <= 0:

        return False, "dropoff_not_after_pickup"

    # --------------------------------------------------------
    # VALID EVENT
    # --------------------------------------------------------

    return True, None


# ============================================================
# MESSAGE PROCESSING
# ============================================================

def process_message(message):

    stats.received += 1

    try:

        # ----------------------------------------------------
        # Decode JSON
        # ----------------------------------------------------

        raw_value = message.value.decode("utf-8")

        event = json.loads(raw_value)

        # ----------------------------------------------------
        # Validate event
        # ----------------------------------------------------

        valid, reason = validate_event(event)

        if not valid:

            stats.invalid += 1
            stats.rejection_reasons[reason] += 1

            logger.warning(
                "REJECTED EVENT | topic=%s | partition=%s | offset=%s | reason=%s",
                message.topic,
                message.partition,
                message.offset,
                reason,
            )

            # Invalid event is handled as a business rejection.
            # It can therefore be committed.
            return "invalid"

        # ----------------------------------------------------
        # Valid event
        # ----------------------------------------------------

        stats.valid += 1

        return "valid"

    except UnicodeDecodeError:

        stats.invalid += 1
        stats.rejection_reasons["invalid_utf8"] += 1

        logger.warning(
            "REJECTED MESSAGE | partition=%s | offset=%s | reason=invalid_utf8",
            message.partition,
            message.offset,
        )

        return "invalid"

    except json.JSONDecodeError:

        stats.invalid += 1
        stats.rejection_reasons["invalid_json"] += 1

        logger.warning(
            "REJECTED MESSAGE | partition=%s | offset=%s | reason=invalid_json",
            message.partition,
            message.offset,
        )

        return "invalid"

    except Exception:

        stats.errors += 1

        logger.exception(
            "TECHNICAL PROCESSING ERROR | partition=%s | offset=%s",
            message.partition,
            message.offset,
        )

        # Technical error must not be committed.
        return "error"


# ============================================================
# KAFKA CONSUMER CREATION
# ============================================================



def process_finalized_observations(finalized):
    """Evaluate and persist alerts for every finalized observation."""
    if not finalized:
        return

    if alert_integration is None:
        logger.error(
            "Finalized observations received, but AlertIntegration is unavailable."
        )
        return

    alert_counts = {
        "NORMAL": 0,
        "HIGH DEMAND": 0,
        "INSUFFICIENT REFERENCE": 0,
    }
    alert_errors = 0
    persistence_errors = 0

    for observation in finalized:
        try:
            alert = alert_integration.evaluate_observation(observation)
            status = alert["status"]

            if state_store is not None:
                try:
                    state_store.save_alert(
                        observation["observation_id"],
                        alert,
                    )
                except Exception:
                    persistence_errors += 1
                    logger.exception(
                        "Alert persistence failed for observation_id=%s",
                        observation.get("observation_id"),
                    )

            if status in alert_counts:
                alert_counts[status] += 1

            if status == "HIGH DEMAND":
                logger.warning(
                    "HIGH DEMAND ALERT | location=%s | day=%s | hour=%s | observed=%s | expected=%s | score=%s%% | %s",
                    alert["location_id"],
                    alert["day_of_week"],
                    alert["hour"],
                    alert["observed"],
                    alert["expected"],
                    alert["score_percent"],
                    alert["explanation"],
                )

        except Exception:
            alert_errors += 1
            logger.exception("Alert evaluation failed for finalized observation.")

    logger.info(
        "ALERT SUMMARY | normal=%d | high_demand=%d | insufficient_reference=%d | evaluation_errors=%d | persistence_errors=%d",
        alert_counts["NORMAL"],
        alert_counts["HIGH DEMAND"],
        alert_counts["INSUFFICIENT REFERENCE"],
        alert_errors,
        persistence_errors,
    )


def process_message_integrated(message):
    result = process_message(message)

    if result != "valid":
        return result

    try:
        event = json.loads(message.value.decode("utf-8"))

        engine_result = streaming_engine.process_event(
            event=event,
            run_id=active_run_id,
            partition_id=message.partition,
            now=datetime.now().isoformat(),
            topic=message.topic,
            kafka_offset=message.offset,
        )

        process_finalized_observations(
            engine_result.get("finalized", [])
        )

        return "valid"

    except Exception:
        stats.errors += 1
        logger.exception(
            "STREAMING ENGINE ERROR | partition=%s | offset=%s",
            message.partition,
            message.offset,
        )
        return "error"

def create_consumer():

    logger.info("Connecting to Kafka...")
    logger.info("Bootstrap servers: %s", config.BOOTSTRAP_SERVERS)
    logger.info("Topic: %s", config.TOPIC_NAME)
    logger.info("Consumer group: %s", config.GROUP_ID)

    consumer = KafkaConsumer(
        config.TOPIC_NAME,

        bootstrap_servers=config.BOOTSTRAP_SERVERS,

        group_id=config.GROUP_ID,

        auto_offset_reset=config.AUTO_OFFSET_RESET,

        enable_auto_commit=False,

        max_poll_records=config.MAX_POLL_RECORDS,

        max_poll_interval_ms=config.MAX_POLL_INTERVAL_MS,

        session_timeout_ms=config.SESSION_TIMEOUT_MS,

        heartbeat_interval_ms=config.HEARTBEAT_INTERVAL_MS,
    )

    logger.info("Kafka Consumer created successfully.")

    return consumer


# ============================================================
# MANUAL OFFSET COMMIT
# ============================================================

def commit_processed_offsets(consumer, offsets):

    if not offsets:

        return True

    try:

        consumer.commit(offsets=offsets)

        for topic_partition, offset_metadata in offsets.items():

            logger.info(
                "COMMIT SUCCESS | topic=%s | partition=%s | next_offset=%s",
                topic_partition.topic,
                topic_partition.partition,
                offset_metadata.offset,
            )

        return True

    except KafkaError:

        stats.errors += 1

        logger.exception("Kafka offset commit failed.")

        return False

    except Exception:

        stats.errors += 1

        logger.exception("Unexpected commit error.")

        return False


# ============================================================
# CONSUMPTION LOOP
# ============================================================

def consume(consumer):

    global running

    logger.info("=" * 65)
    logger.info("P04 CONSUMER STARTED")
    logger.info("Waiting for Kafka messages...")
    logger.info("=" * 65)

    try:

        while running:

            records = consumer.poll(
                timeout_ms=config.POLL_TIMEOUT_MS,
                max_records=config.MAX_POLL_RECORDS,
            )

            # Commit map
            # ------------------------------------------------

            offsets_to_commit = {}

            batch_valid = 0
            batch_invalid = 0
            batch_errors = 0

            # ------------------------------------------------
            # Process each partition independently
            # ------------------------------------------------

            for topic_partition, messages in records.items():

                last_processed_offset = None

                for message in messages:

                    # Respect shutdown signal
                    if not running:

                        break

                    result = process_message_integrated(message)

                    # ----------------------------------------
                    # Successfully handled valid event
                    # ----------------------------------------

                    if result == "valid":

                        batch_valid += 1

                        last_processed_offset = (
                            message.offset + 1
                        )

                    # ----------------------------------------
                    # Business rejection
                    # ----------------------------------------

                    elif result == "invalid":

                        batch_invalid += 1

                        # Rejected event is handled and counted.
                        last_processed_offset = (
                            message.offset + 1
                        )

                    # ----------------------------------------
                    # Technical failure
                    # ----------------------------------------

                    elif result == "error":

                        batch_errors += 1

                        # Stop processing this partition.
                        # Do not commit this failed event.
                        break

                # ------------------------------------------------
                # Explicit offset for this partition
                # ------------------------------------------------

                if last_processed_offset is not None:

                    offsets_to_commit[
                        topic_partition
                    ] = OffsetAndMetadata(
                        last_processed_offset
                    )

            # ------------------------------------------------
            # Commit only offsets processed in this poll
            # ------------------------------------------------

            if offsets_to_commit:

                commit_success = commit_processed_offsets(
                    consumer,
                    offsets_to_commit,
                )

                # Persist local offsets and run counters only after
                # successful Kafka commit.
                if commit_success and state_store is not None and active_run_id:

                    try:

                        for topic_partition, metadata in offsets_to_commit.items():

                            state_store.save_offset(
                                active_run_id,
                                topic_partition.topic,
                                topic_partition.partition,
                                metadata.offset,
                            )

                        state_store._execute(
                            """
                            UPDATE replay_metadata
                            SET processed_count = processed_count + ?,
                                rejected_count = rejected_count + ?,
                                updated_at = CURRENT_TIMESTAMP
                            WHERE run_id = ?
                            """,
                            (
                                batch_valid,
                                batch_invalid,
                                active_run_id,
                            ),
                        )

                        logger.info(
                            "SQLite checkpoint saved | valid=%d | rejected=%d | partitions=%d",
                            batch_valid,
                            batch_invalid,
                            len(offsets_to_commit),
                        )

                        # Persist event-time and partition state after Kafka commit.
                        try:
                            streaming_engine.persist_state(
                                active_run_id,
                                topic=config.TOPIC_NAME,
                                replay_mode="TEST",
                                engine_status="RUNNING",
                                checkpoint_time=datetime.now().isoformat(),
                            )
                            logger.info("Streaming state checkpoint persisted.")
                        except Exception:
                            logger.exception("Streaming state checkpoint persistence failed.")


                    except Exception:

                        stats.errors += 1
                        logger.exception("SQLite checkpoint persistence failed.")

            # ------------------------------------------------
            # Batch statistics
            # ------------------------------------------------

            logger.info(
                "BATCH SUMMARY | valid=%d | invalid=%d | errors=%d | total_received=%d",
                batch_valid,
                batch_invalid,
                batch_errors,
                stats.received,
            )

            # IDLE PARTITION DETECTION
            if streaming_engine is not None and active_run_id:

                current_time = datetime.now().isoformat()

                # BACKLOG-AWARE IDLE DETECTION
                # Fail-safe: if lag cannot be verified, no partition
                # is eligible for idle status.
                zero_lag_partition_ids = set()

                try:
                    expected_partitions = [
                        TopicPartition(config.TOPIC_NAME, pid)
                        for pid in (0, 1, 2)
                    ]

                    assigned = consumer.assignment()
                    end_offsets = consumer.end_offsets(
                        expected_partitions
                    )

                    for tp in expected_partitions:
                        if tp not in assigned:
                            continue

                        position = consumer.position(tp)
                        end_offset = end_offsets.get(tp)

                        if (
                            end_offset is not None
                            and position >= end_offset
                        ):
                            zero_lag_partition_ids.add(
                                tp.partition
                            )

                except Exception:
                    logger.exception(
                        "Kafka lag check failed; fail-safe keeps "
                        "partitions active."
                    )
                    zero_lag_partition_ids.clear()

                newly_idle = streaming_engine.detect_idle_partitions(
                    current_time,
                    zero_lag_partition_ids=zero_lag_partition_ids,
                )

                if newly_idle:
                    logger.info(
                        "Partitions marked IDLE: %s",
                        newly_idle,
                    )

                # FINALIZE WINDOWS
                finalized = streaming_engine.finalize_due_windows(
                    active_run_id,
                    current_time,
                )

                if finalized:
                    logger.info(
                        "Windows finalized: %d",
                        len(finalized),
                    )
                    process_finalized_observations(finalized)

    except KafkaError:

        stats.errors += 1

        logger.exception("Kafka consumption failure.")

    except Exception:

        stats.errors += 1

        logger.exception("Unexpected error in consumption loop.")


# ============================================================
# MAIN
# ============================================================

def main():

    consumer = None
    exit_code = 0

    try:

        # Initialize StateStore and StreamingEngine
        global streaming_engine, state_store, active_run_id, alert_integration

        import uuid
        from pathlib import Path

        project_root = Path(r"C:\P04")
        engine_path = project_root / "kafka" / "streaming" / "engine"
        state_path = project_root / "kafka" / "streaming" / "state"
        alert_path = project_root / "kafka" / "alert-engine"

        sys.path.insert(0, str(engine_path))
        sys.path.insert(0, str(state_path))
        sys.path.insert(0, str(alert_path))

        from state_store import StateStore
        from streaming_engine import StreamingEngine
        from alert_integration import AlertIntegration
        # Initialize Alert Engine with historical MR2 profiles
        profile_path = (
            project_root
            / "hadoop"
            / "mr2"
            / "mr2-historical-profiles"
            / "mr2-profiles.tsv"
        )

        alert_integration = AlertIntegration(
            str(profile_path),
            threshold_percent=100.0,
        )

        logger.info("Alert Integration initialized with MR2 profiles.")

        db_path = engine_path / "test_runtime" / "consumer_runtime.db"
        schema_path = state_path / "schema.sql"

        state_store = StateStore(
            str(db_path),
            schema_path=str(schema_path),
        )
        state_store.initialize()

        active_run_id = "consumer_" + uuid.uuid4().hex[:12]

        state_store.create_run(
            run_id=active_run_id,
            source_file="Kafka topic taxi-trips",
            dataset_period="2025-03",
            replay_mode="TEST",
            status="RUNNING",
            started_at=datetime.now().isoformat(),
        )

        streaming_engine = StreamingEngine(
            state_store,
            allowed_lateness_seconds=120,
            idle_timeout_seconds=60,
        )

        restored = streaming_engine.restore_active_windows(active_run_id)
        logger.info("Restored active windows: %s", restored)
        logger.info("Streaming run: %s", active_run_id)

        consumer = create_consumer()

        consume(consumer)

    except KeyboardInterrupt:

        logger.warning("Consumer interrupted by user.")

        exit_code = 130

    except Exception:

        logger.exception("Fatal Consumer error.")

        exit_code = 1

    finally:

        if consumer is not None:

            try:

                consumer.close()

                logger.info("Kafka Consumer closed.")

            except Exception:

                logger.exception("Error closing Kafka Consumer.")

                exit_code = 1

        if state_store is not None:

            try:
                state_store.update_run_status(
                    active_run_id,
                    "INTERRUPTED",
                    ended_at=datetime.now().isoformat(),
                )
            except Exception:
                logger.exception("Run status update failed during shutdown.")

            try:
                state_store.close()
                logger.info("StateStore closed.")
            except Exception:
                logger.exception("StateStore close failed during shutdown.")

        stats.log_summary()

        logger.info("Consumer shutdown completed.")

    return exit_code


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":

    sys.exit(main())
