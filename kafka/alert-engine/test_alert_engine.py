from profile_loader import ProfileLoader
from alert_engine import AlertEngine

profile_path = (
    r"C:\P04\hadoop\mr2\mr2-historical-profiles"
    r"\mr2-profiles.tsv"
)

loader = ProfileLoader(profile_path)
result = loader.load()

engine = AlertEngine(loader, threshold_percent=100.0)

location_id, day_of_week, hour = 1, 1, 11
profile = loader.get_profile(location_id, day_of_week, hour)
expected = profile["expected_demand"]

# Test 1: NORMAL
normal = engine.evaluate(
    location_id, day_of_week, hour, expected
)
assert normal["status"] == "NORMAL"

# Test 2: HIGH DEMAND (+200%)
high = engine.evaluate(
    location_id, day_of_week, hour, expected * 3
)
assert high["status"] == "HIGH DEMAND"
assert high["score_percent"] == 200.0

# Test 3: INSUFFICIENT REFERENCE
missing = engine.evaluate(
    999999, day_of_week, hour, 10
)
assert missing["status"] == "INSUFFICIENT REFERENCE"
assert missing["expected"] is None

# Test 4: ZERO OBSERVED
zero = engine.evaluate(
    location_id, day_of_week, hour, 0
)
assert zero["status"] == "NORMAL"
assert zero["score_percent"] == -100.0

print("=" * 55)
print("ALERT ENGINE TESTS")
print("=" * 55)
print(f"[PASS] NORMAL               : {normal['status']}")
print(f"[PASS] HIGH DEMAND         : {high['status']} ({high['score_percent']}%)")
print(f"[PASS] INSUFFICIENT REF.   : {missing['status']}")
print(f"[PASS] ZERO OBSERVED      : {zero['status']} ({zero['score_percent']}%)")
print("=" * 55)
print("4/4 TESTS PASSED")
print("=" * 55)
