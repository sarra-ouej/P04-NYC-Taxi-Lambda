from datetime import datetime, timedelta, timezone


class WatermarkManager:
    """Event-time watermarks with active/idle Kafka partition tracking."""

    def __init__(self, allowed_lateness_seconds=120, expected_partition_ids=None):
        if (
            isinstance(allowed_lateness_seconds, bool)
            or not isinstance(allowed_lateness_seconds, (int, float))
            or allowed_lateness_seconds < 0
        ):
            raise ValueError("allowed_lateness_seconds must be >= 0")

        self.allowed_lateness = timedelta(seconds=allowed_lateness_seconds)
        self.expected_partition_ids = (
            None if expected_partition_ids is None
            else set(expected_partition_ids)
        )

        if self.expected_partition_ids is not None:
            for partition_id in self.expected_partition_ids:
                if (
                    isinstance(partition_id, bool)
                    or not isinstance(partition_id, int)
                    or partition_id < 0
                ):
                    raise ValueError(
                        "expected partition IDs must be non-negative integers"
                    )

        self.partitions = {}

        if self.expected_partition_ids is not None:
            for partition_id in self.expected_partition_ids:
                self.partitions[partition_id] = {
                    "max_event_time": None,
                    "local_watermark": None,
                    "is_idle": False,
                }

        self.global_watermark = None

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
            raise ValueError("event_time must be datetime or ISO string")

        # Normalize aware timestamps to UTC-naive for consistent comparison.
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt

    def observe_event(self, partition_id, event_time):
        if (
            isinstance(partition_id, bool)
            or not isinstance(partition_id, int)
            or partition_id < 0
        ):
            raise ValueError("partition_id must be a non-negative integer")

        event_time = self._parse_time(event_time)

        state = self.partitions.setdefault(
            partition_id,
            {
                "max_event_time": None,
                "local_watermark": None,
                "is_idle": False,
            },
        )

        previous_max = state["max_event_time"]
        if previous_max is None or event_time > previous_max:
            state["max_event_time"] = event_time

        candidate = state["max_event_time"] - self.allowed_lateness
        previous_wm = state["local_watermark"]

        # Watermark is monotonic for each partition.
        if previous_wm is None or candidate > previous_wm:
            state["local_watermark"] = candidate

        state["is_idle"] = False
        self._recalculate_global()

        return state["local_watermark"]

    def mark_idle(self, partition_id):
        if partition_id not in self.partitions:
            return False

        self.partitions[partition_id]["is_idle"] = True
        self._recalculate_global()
        return True

    def mark_active(self, partition_id):
        if partition_id not in self.partitions:
            return False

        self.partitions[partition_id]["is_idle"] = False
        self._recalculate_global()
        return True

    def _recalculate_global(self):
        # Only active expected partitions participate in the global watermark.
        # An active partition without a local watermark blocks advancement.
        if self.expected_partition_ids is not None:
            participating_ids = [
                partition_id
                for partition_id in self.expected_partition_ids
                if not self.partitions[partition_id]["is_idle"]
            ]

            # If every expected partition is idle, keep the current watermark.
            if not participating_ids:
                return

            participating_states = [
                self.partitions[partition_id]
                for partition_id in participating_ids
            ]

            # Safety barrier: every active partition must have a watermark.
            if any(state["local_watermark"] is None
                   for state in participating_states):
                return

            initialized = [
                state["local_watermark"]
                for state in participating_states
            ]

        else:
            participating_states = [
                state for state in self.partitions.values()
                if not state["is_idle"]
            ]

            if not participating_states:
                return

            if any(state["local_watermark"] is None
                   for state in participating_states):
                return

            initialized = [
                state["local_watermark"]
                for state in participating_states
            ]

        candidate = min(initialized)

        # Global watermark is monotonic; it never moves backward.
        if (
            self.global_watermark is None
            or candidate > self.global_watermark
        ):
            self.global_watermark = candidate

    def get_local_watermark(self, partition_id):
        state = self.partitions.get(partition_id)
        return None if state is None else state["local_watermark"]

    def get_partition_state(self, partition_id):
        state = self.partitions.get(partition_id)
        if state is None:
            return None

        return {
            "max_event_time": state["max_event_time"],
            "local_watermark": state["local_watermark"],
            "is_idle": state["is_idle"],
        }

    def get_global_watermark(self):
        return self.global_watermark

    def get_active_partitions(self):
        return [
            partition_id
            for partition_id, state in self.partitions.items()
            if not state["is_idle"]
        ]

    def get_idle_partitions(self):
        return [
            partition_id
            for partition_id, state in self.partitions.items()
            if state["is_idle"]
        ]
