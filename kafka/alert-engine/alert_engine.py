import math
from datetime import datetime, timezone

from profile_loader import ProfileLoader


class AlertEngine:
    HIGH_DEMAND_THRESHOLD_PERCENT = 100.0

    def __init__(self, profile_loader, threshold_percent=None):
        self.profile_loader = profile_loader

        if threshold_percent is None:
            threshold_percent = self.HIGH_DEMAND_THRESHOLD_PERCENT

        if (
            not isinstance(threshold_percent, (int, float))
            or not math.isfinite(threshold_percent)
            or threshold_percent < 0
        ):
            raise ValueError("Threshold must be a finite non-negative number.")

        self.threshold_percent = float(threshold_percent)

    def evaluate(self, location_id, day_of_week, hour, observed_count):
        if (
            not isinstance(observed_count, (int, float))
            or not math.isfinite(observed_count)
            or observed_count < 0
        ):
            raise ValueError("observed_count must be finite and non-negative.")

        profile = self.profile_loader.get_profile(
            location_id, day_of_week, hour
        )

        timestamp = datetime.now(timezone.utc).isoformat()

        if profile is None:
            return self._insufficient_reference(
                location_id, day_of_week, hour, observed_count, timestamp,
                "Historical profile not found."
            )

        expected = profile["expected_demand"]

        if expected <= 0:
            return self._insufficient_reference(
                location_id, day_of_week, hour, observed_count, timestamp,
                "Historical expected demand is zero."
            )

        difference = observed_count - expected
        score_percent = (difference / expected) * 100.0

        status = (
            "HIGH DEMAND"
            if score_percent >= self.threshold_percent
            else "NORMAL"
        )

        return {
            "timestamp": timestamp,
            "location_id": location_id,
            "day_of_week": day_of_week,
            "hour": hour,
            "observed": observed_count,
            "expected": expected,
            "difference": difference,
            "score_percent": round(score_percent, 2),
            "threshold_percent": self.threshold_percent,
            "status": status,
            "explanation": self._explain(
                status, observed_count, expected, difference, score_percent
            ),
        }

    def _insufficient_reference(
        self, location_id, day_of_week, hour, observed, timestamp, reason
    ):
        return {
            "timestamp": timestamp,
            "location_id": location_id,
            "day_of_week": day_of_week,
            "hour": hour,
            "observed": observed,
            "expected": None,
            "difference": None,
            "score_percent": None,
            "threshold_percent": self.threshold_percent,
            "status": "INSUFFICIENT REFERENCE",
            "explanation": reason,
        }

    @staticmethod
    def _explain(status, observed, expected, difference, score):
        if status == "HIGH DEMAND":
            return (
                f"Observed demand ({observed}) is {score:.2f}% above "
                f"historical expected demand ({expected}). "
                f"Difference: +{difference:.2f} trips."
            )

        return (
            f"Observed demand ({observed}) is within the configured threshold "
            f"compared with historical expected demand ({expected}). "
            f"Difference: {difference:.2f} trips; variation: {score:.2f}%."
        )


if __name__ == "__main__":
    profile_path = (
        r"C:\P04\hadoop\mr2\mr2-historical-profiles"
        r"\mr2-profiles.tsv"
    )

    loader = ProfileLoader(profile_path)
    result = loader.load()

    engine = AlertEngine(loader, threshold_percent=100.0)

    # Demonstration using a real historical profile key.
    location_id, day_of_week, hour = 1, 1, 11

    profile = loader.get_profile(location_id, day_of_week, hour)
    expected = profile["expected_demand"]

    print("===== ALERT ENGINE DEMONSTRATION =====")
    print(f"Historical expected demand: {expected}")

    normal_alert = engine.evaluate(
        location_id, day_of_week, hour, observed_count=expected
    )

    high_alert = engine.evaluate(
        location_id, day_of_week, hour, observed_count=expected * 3
    )

    missing_alert = engine.evaluate(
        999999, day_of_week, hour, observed_count=10
    )

    import json

    print("\n--- NORMAL ---")
    print(json.dumps(normal_alert, indent=2))

    print("\n--- HIGH DEMAND ---")
    print(json.dumps(high_alert, indent=2))

    print("\n--- INSUFFICIENT REFERENCE ---")
    print(json.dumps(missing_alert, indent=2))
