from pathlib import Path

from alert_engine import AlertEngine
from profile_loader import ProfileLoader


class AlertIntegration:
    """Bridge between finalized streaming observations and AlertEngine."""

    DAY_MAPPING = {
        "Monday": 1,
        "Tuesday": 2,
        "Wednesday": 3,
        "Thursday": 4,
        "Friday": 5,
        "Saturday": 6,
        "Sunday": 7,
    }

    def __init__(self, profile_path, threshold_percent=100.0):
        self.profile_loader = ProfileLoader(profile_path)

        self.load_result = self.profile_loader.load()

        self.engine = AlertEngine(
            self.profile_loader,
            threshold_percent=threshold_percent,
        )

    @classmethod
    def normalize_day(cls, day):
        if isinstance(day, int) and 1 <= day <= 7:
            return day

        if isinstance(day, str):
            normalized = cls.DAY_MAPPING.get(day.strip())

            if normalized is not None:
                return normalized

        raise ValueError(f"Invalid day_of_week: {day!r}")

    def evaluate_observation(self, observation):
        location_id = observation["pu_location_id"]
        day_of_week = self.normalize_day(observation["day_of_week"])
        hour = observation["window_hour"]
        observed_count = observation["count"]

        return self.engine.evaluate(
            location_id=location_id,
            day_of_week=day_of_week,
            hour=hour,
            observed_count=observed_count,
        )

    def evaluate_finalized(self, observations):
        alerts = []

        for observation in observations:
            alert = self.evaluate_observation(observation)
            alerts.append(alert)

        return alerts
