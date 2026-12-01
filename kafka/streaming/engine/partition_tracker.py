from datetime import datetime, timedelta, timezone


class PartitionTracker:
    """Tracks Kafka partition activity and detects idle partitions."""

    def __init__(self, idle_timeout_seconds=60):
        if (
            isinstance(idle_timeout_seconds, bool)
            or not isinstance(idle_timeout_seconds, (int, float))
            or idle_timeout_seconds <= 0
        ):
            raise ValueError("idle_timeout_seconds must be positive")

        self.idle_timeout = timedelta(seconds=idle_timeout_seconds)
        self.partitions = {}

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
            raise ValueError("timestamp must be datetime or ISO string")

        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)

        return dt

    @staticmethod
    def _validate_partition(partition_id):
        if (
            isinstance(partition_id, bool)
            or not isinstance(partition_id, int)
            or partition_id < 0
        ):
            raise ValueError("partition_id must be a non-negative integer")

    def register_partition(self, partition_id, now):
        self._validate_partition(partition_id)
        now = self._parse_time(now)

        if partition_id not in self.partitions:
            self.partitions[partition_id] = {
                "last_activity": now,
                "is_idle": False,
            }

    def record_activity(self, partition_id, now):
        self._validate_partition(partition_id)
        now = self._parse_time(now)

        state = self.partitions.setdefault(
            partition_id,
            {
                "last_activity": now,
                "is_idle": False,
            },
        )

        state["last_activity"] = now
        state["is_idle"] = False

        return state

    def detect_idle(self, now, eligible_partition_ids=None):
        now = self._parse_time(now)
        newly_idle = []

        eligible = (
            None if eligible_partition_ids is None
            else set(eligible_partition_ids)
        )

        for partition_id, state in self.partitions.items():
            if eligible is not None and partition_id not in eligible:
                continue

            elapsed = now - state["last_activity"]

            if elapsed >= self.idle_timeout and not state["is_idle"]:
                state["is_idle"] = True
                newly_idle.append(partition_id)

        return newly_idle

    def get_partition_state(self, partition_id):
        state = self.partitions.get(partition_id)
        if state is None:
            return None

        return {
            "last_activity": state["last_activity"],
            "is_idle": state["is_idle"],
        }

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

    def get_all_partitions(self):
        return {
            partition_id: {
                "last_activity": state["last_activity"],
                "is_idle": state["is_idle"],
            }
            for partition_id, state in self.partitions.items()
        }
