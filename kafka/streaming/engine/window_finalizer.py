from datetime import datetime, timezone
from uuid import uuid5, NAMESPACE_URL


class WindowFinalizer:
    """Finalize eligible hourly windows through the StateStore API."""

    def __init__(self, state_store, aggregator):
        self.state_store = state_store
        self.aggregator = aggregator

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
            raise ValueError("Timestamp must be datetime or ISO string")

        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)

        return dt

    @staticmethod
    def _observation_id(run_id, pu, window_date, hour):
        identity = f"{run_id}|{pu}|{window_date}|{hour}"
        return str(uuid5(NAMESPACE_URL, identity))

    def finalize_eligible(self, run_id, watermark, finalized_at):
        watermark = self._parse_time(watermark)
        finalized_at = self._parse_time(finalized_at)

        finalized = []
        candidates = []

        for key, window in list(self.aggregator.windows.items()):
            if window["run_id"] != run_id:
                continue

            end = self._parse_time(window["window_end"])

            if end <= watermark:
                candidates.append((key, window))

        # Deterministic order for reproducible finalization.
        candidates.sort(
            key=lambda item: (
                item[1]["window_start"],
                item[1]["pu_location_id"],
            )
        )

        for key, window in candidates:
            pu = window["pu_location_id"]
            date_text = window["window_date"]
            hour = window["window_hour"]

            date_obj = datetime.fromisoformat(date_text).date()

            observation = {
                "observation_id": self._observation_id(
                    run_id, pu, date_text, hour
                ),
                "run_id": run_id,
                "pu_location_id": pu,
                "window_date": date_text,
                "day_of_week": (
                    "Monday", "Tuesday", "Wednesday", "Thursday",
                    "Friday", "Saturday", "Sunday"
                )[date_obj.weekday()],
                "window_hour": hour,
                "window_start": window["window_start"],
                "window_end": window["window_end"],
                "count": window["count"],
                "sum_duration": window["sum_duration"],
                "sum_distance": window["sum_distance"],
                "min_event_time": window.get("min_event_time").isoformat(),
                "max_event_time": window.get("max_event_time").isoformat(),
                "finalized_at": finalized_at.isoformat(),
                "finalization_reason": "WATERMARK",
            }

            # Persistence must succeed before removing in-memory state.
            self.state_store.finalize_window(window, observation)

            del self.aggregator.windows[key]
            finalized.append(observation)

        return finalized
