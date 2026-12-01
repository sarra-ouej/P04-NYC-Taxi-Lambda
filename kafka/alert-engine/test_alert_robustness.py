import json
from profile_loader import ProfileLoader
from alert_engine import AlertEngine

path = (
    r"C:\P04\hadoop\mr2\mr2-historical-profiles"
    r"\mr2-profiles.tsv"
)

loader = ProfileLoader(path)
loader.load()
engine = AlertEngine(loader, threshold_percent=100.0)

key = (1, 1, 11)
profile = loader.get_profile(*key)
expected = profile["expected_demand"]

# Boundary: exactly +100%
boundary = engine.evaluate(*key, observed_count=expected * 2)
assert boundary["status"] == "HIGH DEMAND"
assert boundary["score_percent"] == 100.0

# Invalid negative observed value
try:
    engine.evaluate(*key, observed_count=-1)
    raise AssertionError("Negative observed count was accepted")
except ValueError:
    pass

# JSON serialization
serialized = json.dumps(boundary)
assert isinstance(serialized, str)

print("[PASS] Threshold boundary (+100%)")
print("[PASS] Negative input rejected")
print("[PASS] Alert JSON serialization")
print("3/3 ROBUSTNESS TESTS PASSED")
