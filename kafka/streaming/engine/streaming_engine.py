from datetime import datetime, timezone

from window_aggregator import WindowAggregator
from watermark_manager import WatermarkManager
from partition_tracker import PartitionTracker
from window_finalizer import WindowFinalizer
from late_event_handler import LateEventHandler


class StreamingEngine:
    """Coordinates aggregation, partition activity, watermarks and finalization."""

    def __init__(
        self,
        state_store,
        allowed_lateness_seconds=120,
        idle_timeout_seconds=60,
    ):
        self.state_store = state_store
        self.aggregator = WindowAggregator()
        # P04 taxi-trips topic: partitions 0, 1, 2.
        # Global watermark waits for all expected partitions.
        self.watermark_manager = WatermarkManager(
            allowed_lateness_seconds,
            expected_partition_ids=(0, 1, 2),
        )
        self.partition_tracker = PartitionTracker(
            idle_timeout_seconds
        )

        # Register expected partitions from startup so even silent
        # partitions can become idle after the configured timeout.
        startup_time = datetime.now().isoformat()
        for partition_id in (0, 1, 2):
            self.partition_tracker.register_partition(
                partition_id, startup_time
            )
        self.finalizer = WindowFinalizer(
            state_store,
            self.aggregator
        )
        self.late_event_handler = LateEventHandler(state_store)


    def restore_active_windows(self, run_id):
        """Restore persisted active windows into the in-memory aggregator."""
        restored = self.state_store.load_active_windows(run_id)

        for window in restored:
            key = (
                window["run_id"],
                window["pu_location_id"],
                window["window_date"],
                window["window_hour"],
            )

            restored_window = dict(window)

            min_time = restored_window.get("min_event_time")
            max_time = restored_window.get("max_event_time")

            if min_time is not None:
                restored_window["min_event_time"] = (
                    self.aggregator._parse_datetime(min_time)
                )

            if max_time is not None:
                restored_window["max_event_time"] = (
                    self.aggregator._parse_datetime(max_time)
                )

            self.aggregator.windows[key] = restored_window

        return len(restored)

    @staticmethod
    def _parse_time(value):
        if isinstance(value, datetime):
            dt = value
        elif isinstance(value, str):
            text = value.strip()
            if text.endswith("Z"):
                text = text[:-1] + "+00:00"
            dt = datetime.fromisoformat(text)
        else:
            raise ValueError("now must be datetime or ISO string")

        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)

        return dt

    def process_event(
        self,
        event,
        run_id,
        partition_id,
        now=None,
        topic="taxi-trips",
        kafka_offset=None,
    ):
        event_time = self.aggregator._parse_datetime(
            event["pickup_datetime"]
        )

        processing_time = (
            self._parse_time(now) if now is not None else event_time
        )

        # Check finalized window BEFORE any aggregation.
        late_result = self.late_event_handler.classify(event, run_id)

        if late_result["classification"] == "LATE_EVENT":
            if kafka_offset is None:
                raise ValueError(
                    "kafka_offset is required to persist a late event"
                )

            late_result = self.late_event_handler.record_if_late(
                event,
                run_id,
                topic,
                partition_id,
                kafka_offset,
            )

            return {
                "classification": "LATE_EVENT",
                "late_event": late_result,
                "updated_window": None,
                "local_watermark": None,
                "global_watermark": self.watermark_manager.get_global_watermark(),
                "finalized": [],
            }

        # Normal event processing.
        self.partition_tracker.record_activity(
            partition_id, processing_time
        )

        local_watermark = self.watermark_manager.observe_event(
            partition_id, event_time
        )

        updated_window = self.aggregator.add_event(event, run_id)

        # Persist the active window before attempting finalization.
        self.state_store.save_active_window(updated_window)

        global_watermark = self.watermark_manager.get_global_watermark()

        finalized = []
        if global_watermark is not None:
            finalized = self.finalizer.finalize_eligible(
                run_id,
                global_watermark,
                processing_time,
            )

        return {
            "classification": "ACCEPT",
            "late_event": None,
            "updated_window": updated_window,
            "local_watermark": local_watermark,
            "global_watermark": global_watermark,
            "finalized": finalized,
        }

    def detect_idle_partitions(
        self,
        now,
        zero_lag_partition_ids=None,
    ):
        now = self._parse_time(now)

        newly_idle = self.partition_tracker.detect_idle(
            now,
            eligible_partition_ids=zero_lag_partition_ids,
        )

        for partition_id in newly_idle:
            self.watermark_manager.mark_idle(partition_id)

        return newly_idle

    def finalize_due_windows(self, run_id, finalized_at):
        watermark = self.watermark_manager.get_global_watermark()

        if watermark is None:
            return []

        return self.finalizer.finalize_eligible(
            run_id,
            watermark,
            finalized_at,
        )

    def persist_state(
        self,
        run_id,
        topic="taxi-trips",
        replay_mode="TEST",
        engine_status="RUNNING",
        checkpoint_time=None,
    ):
        """Persist partition and global event-time state at checkpoints."""
        checkpoint_time = (
            self._parse_time(checkpoint_time)
            if checkpoint_time is not None
            else datetime.now(timezone.utc).replace(tzinfo=None)
        )
        checkpoint_time = checkpoint_time.isoformat()

        partition_states = self.watermark_manager.partitions
        event_times = [
            state["max_event_time"]
            for state in partition_states.values()
            if state["max_event_time"] is not None
        ]
        max_event_time = max(event_times) if event_times else None
        global_watermark = self.watermark_manager.get_global_watermark()

        for partition_id in (0, 1, 2):
            watermark_state = self.watermark_manager.get_partition_state(partition_id)
            tracker_state = self.partition_tracker.get_partition_state(partition_id)

            if watermark_state is None:
                watermark_state = {
                    "max_event_time": None,
                    "local_watermark": None,
                    "is_idle": False,
                }

            self.state_store.save_partition_state({
                "run_id": run_id,
                "topic": topic,
                "partition_id": partition_id,
                "max_event_time": (
                    watermark_state["max_event_time"].isoformat()
                    if watermark_state["max_event_time"] is not None else None
                ),
                "local_watermark": (
                    watermark_state["local_watermark"].isoformat()
                    if watermark_state["local_watermark"] is not None else None
                ),
                "last_activity_at": (
                    tracker_state["last_activity"].isoformat()
                    if tracker_state and tracker_state["last_activity"] is not None
                    else None
                ),
                "is_idle": bool(watermark_state["is_idle"]),
            })

        self.state_store.save_streaming_state({
            "run_id": run_id,
            "max_event_time": (
                max_event_time.isoformat() if max_event_time is not None else None
            ),
            "global_watermark": (
                global_watermark.isoformat() if global_watermark is not None else None
            ),
            "allowed_lateness_seconds": int(
                self.watermark_manager.allowed_lateness.total_seconds()
            ),
            "engine_status": engine_status,
            "replay_mode": replay_mode,
            "last_checkpoint_at": checkpoint_time,
        })

    def get_status(self):
        return {
            "global_watermark": self.watermark_manager.get_global_watermark(),
            "active_partitions": self.partition_tracker.get_active_partitions(),
            "idle_partitions": self.partition_tracker.get_idle_partitions(),
            "active_windows_count": len(self.aggregator.windows),
            "partition_watermarks": {
                partition_id: self.watermark_manager.get_partition_state(
                    partition_id
                )
                for partition_id in self.watermark_manager.partitions
            },
        }
