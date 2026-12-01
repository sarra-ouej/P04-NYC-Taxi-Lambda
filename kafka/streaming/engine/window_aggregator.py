from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any


class WindowAggregator:
    """Pure hourly tumbling-window aggregator based on pickup event time."""

    def __init__(self):
        self.windows = {}

    @staticmethod
    def _parse_datetime(value: Any) -> datetime:
        if isinstance(value, datetime):
            return value
        if not isinstance(value, str):
            raise ValueError("pickup_datetime must be datetime or ISO string")

        value = value.strip()
        if value.endswith("Z"):
            value = value[:-1] + "+00:00"

        return datetime.fromisoformat(value)

    @staticmethod
    def _decimal(value: Any, field: str) -> Decimal:
        try:
            result = Decimal(str(value))
        except Exception as exc:
            raise ValueError(f"Invalid {field}") from exc

        if not result.is_finite():
            raise ValueError(f"{field} must be finite")

        return result

    @staticmethod
    def _get_location(event):
        if "PULocationID" in event:
            return event["PULocationID"]
        if "pu_location_id" in event:
            return event["pu_location_id"]
        raise ValueError("Missing PULocationID")

    @staticmethod
    def _get_duration(event):
        if "duration_seconds" in event:
            return event["duration_seconds"]
        if "trip_duration_seconds" in event:
            return event["trip_duration_seconds"]
        raise ValueError("Missing duration_seconds")

    @staticmethod
    def _get_distance(event):
        if "distance" in event:
            return event["distance"]
        if "trip_distance" in event:
            return event["trip_distance"]
        raise ValueError("Missing distance")

    def add_event(self, event: dict, run_id: str) -> dict:
        if not isinstance(event, dict):
            raise ValueError("event must be a dictionary")

        pickup = self._parse_datetime(event["pickup_datetime"])
        pu = self._get_location(event)

        if isinstance(pu, bool) or not isinstance(pu, int) or pu <= 0:
            raise ValueError("PULocationID must be a positive integer")

        duration = self._decimal(self._get_duration(event), "duration_seconds")
        distance = self._decimal(self._get_distance(event), "distance")

        if duration <= 0:
            raise ValueError("duration_seconds must be positive")
        if distance <= 0:
            raise ValueError("distance must be positive")

        start = pickup.replace(minute=0, second=0, microsecond=0)
        end = start + timedelta(hours=1)

        key = (run_id, pu, start.date().isoformat(), start.hour)

        if key not in self.windows:
            self.windows[key] = {
                "run_id": run_id,
                "pu_location_id": pu,
                "window_date": start.date().isoformat(),
                "window_hour": start.hour,
                "window_start": start.isoformat(),
                "window_end": end.isoformat(),
                "count": 0,
                "sum_duration": Decimal("0"),
                "sum_distance": Decimal("0"),
                "min_event_time": pickup,
                "max_event_time": pickup,
            }

        window = self.windows[key]
        window["count"] += 1
        window["sum_duration"] += duration
        window["sum_distance"] += distance

        if pickup < window["min_event_time"]:
            window["min_event_time"] = pickup

        if pickup > window["max_event_time"]:
            window["max_event_time"] = pickup

        result = dict(window)
        result["min_event_time"] = result["min_event_time"].isoformat()
        result["max_event_time"] = result["max_event_time"].isoformat()
        return result

    def get_window(self, run_id, pu_location_id, window_date, window_hour):
        key = (run_id, pu_location_id, window_date, window_hour)
        return self.windows.get(key)

    def get_all_windows(self):
        return list(self.windows.values())

    def clear(self):
        self.windows.clear()
