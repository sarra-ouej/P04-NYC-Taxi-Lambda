from datetime import datetime


class LateEventHandler:
    """Detect events targeting windows already finalized in StateStore."""

    def __init__(self, state_store):
        self.state_store = state_store

    @staticmethod
    def _parse_event_time(value):
        if isinstance(value, datetime):
            dt = value
        elif isinstance(value, str):
            text = value.strip()
            if text.endswith("Z"):
                text = text[:-1] + "+00:00"
            dt = datetime.fromisoformat(text)
        else:
            raise ValueError("pickup_datetime must be datetime or ISO string")

        if dt.tzinfo is not None:
            dt = dt.astimezone().replace(tzinfo=None)

        return dt

    def classify(self, event, run_id):
        event_time = self._parse_event_time(event["pickup_datetime"])
        pu = int(event.get("PULocationID", event.get("pu_location_id")))

        date_str = event_time.date().isoformat()
        hour = event_time.hour

        observations = self.state_store.load_observations(
            run_id,
            pu_location_id=pu,
            window_date=date_str,
            window_hour=hour,
        )

        already_finalized = len(observations) > 0

        return {
            "classification": (
                "LATE_EVENT" if already_finalized else "ACCEPT"
            ),
            "reason": (
                "WINDOW_ALREADY_FINALIZED"
                if already_finalized else None
            ),
            "run_id": run_id,
            "pu_location_id": pu,
            "window_date": date_str,
            "window_hour": hour,
            "event_time": event_time.isoformat(),
        }

    def record_if_late(
        self,
        event,
        run_id,
        topic,
        partition_id,
        kafka_offset,
    ):
        result = self.classify(event, run_id)

        if result["classification"] != "LATE_EVENT":
            return result

        late_record = {
            "run_id": run_id,
            "topic": topic,
            "partition_id": partition_id,
            "kafka_offset": kafka_offset,
            "event_time": result["event_time"],
            "pu_location_id": result["pu_location_id"],
            "window_date": result["window_date"],
            "window_hour": result["window_hour"],
            "rejection_reason": result["reason"],
            "event_id": event.get("event_id"),
        }

        self.state_store.save_late_event(late_record)

        result["late_record"] = late_record
        return result
