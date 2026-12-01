import sys
from pathlib import Path

ROOT = Path(r"C:\P04")
ALERT_PATH = ROOT / "kafka" / "alert-engine"

sys.path.insert(0, str(ALERT_PATH))

from alert_integration import AlertIntegration

profile_path = (
    ROOT / "hadoop" / "mr2" / "mr2-historical-profiles"
    / "mr2-profiles.tsv"
)

integration = AlertIntegration(profile_path)

print("Profiles loaded:", integration.load_result["profile_count"])

# Known historical key: location 1, Monday, hour 11
profile = integration.profile_loader.get_profile(1, 1, 11)
assert profile is not None, "Reference profile missing"

expected = profile["expected_demand"]

observations = [
    {
        "pu_location_id": 1,
        "day_of_week": "Monday",
        "window_hour": 11,
        "count": expected,
    },
    {
        "pu_location_id": 1,
        "day_of_week": "Monday",
        "window_hour": 11,
        "count": expected * 3,
    },
    {
        "pu_location_id": 999999,
        "day_of_week": "Monday",
        "window_hour": 11,
        "count": 10,
    },
]

alerts = integration.evaluate_finalized(observations)

assert len(alerts) == 3
assert alerts[0]["status"] == "NORMAL"
assert alerts[1]["status"] == "HIGH DEMAND"
assert alerts[2]["status"] == "INSUFFICIENT REFERENCE"

# Verify weekday mapping
assert integration.normalize_day("Monday") == 1
assert integration.normalize_day("Sunday") == 7

print("\n===== ALERT INTEGRATION TEST =====")
for i, alert in enumerate(alerts, start=1):
    print(f"Test {i}: {alert['status']} | "
          f"Location={alert['location_id']} | "
          f"Observed={alert['observed']} | "
          f"Expected={alert['expected']}")

print("\nALL ALERT INTEGRATION TESTS PASSED")
