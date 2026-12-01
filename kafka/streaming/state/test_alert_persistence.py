import sys
import tempfile
from pathlib import Path

STATE_DIR = Path(__file__).resolve().parent
STATE_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(STATE_DIR))

from state_store import StateStore

passed = 0
failed = 0

def check(name, fn):
    global passed, failed
    try:
        fn()
        passed += 1
        print(f"[PASS] {name}")
    except Exception as exc:
        failed += 1
        print(f"[FAIL] {name}: {type(exc).__name__}: {exc}")

with tempfile.TemporaryDirectory(prefix="p04_alert_test_") as tmp:
    db = Path(tmp) / "alert_test.db"
    store = StateStore(db, STATE_DIR / "schema.sql")
    store.initialize()

    replay_mode = next(iter(store.VALID_REPLAY_MODES))
    day = next(iter(store.VALID_DAYS))
    reason = next(iter(store.VALID_FINALIZATION_REASONS))

    run_id = "TEST_ALERT_PERSISTENCE"

    store.create_run(
        run_id=run_id,
        source_file="test_alert_persistence.csv",
        dataset_period="TEST",
        replay_mode=replay_mode
    )

    def observation(obs_id, location, hour):
        return {
            "observation_id": obs_id,
            "run_id": run_id,
            "pu_location_id": location,
            "window_date": "2026-01-05",
            "day_of_week": day,
            "window_hour": hour,
            "window_start": f"2026-01-05T{hour:02d}:00:00",
            "window_end": f"2026-01-05T{hour:02d}:59:59",
            "count": 10,
            "sum_duration": "100.5",
            "sum_distance": "50.25",
            "min_event_time": None,
            "max_event_time": None,
            "finalized_at": "2026-01-05T12:00:00",
            "finalization_reason": reason
        }

    obs1 = observation("OBS_ALERT_001", 100, 10)
    obs2 = observation("OBS_ALERT_002", 101, 11)

    store.save_observation(obs1)
    store.save_observation(obs2)

    normal_alert = {
        "status": "NORMAL",
        "observed": 10,
        "expected": 12,
        "difference": -2,
        "score_percent": -16.67,
        "threshold_percent": 100,
        "explanation": "Observed demand is within the configured threshold."
    }

    insufficient_alert = {
        "status": "INSUFFICIENT REFERENCE",
        "observed": 10,
        "expected": None,
        "difference": None,
        "score_percent": None,
        "threshold_percent": 100,
        "explanation": "No historical reference available."
    }

    check("Save NORMAL alert", lambda: store.save_alert("OBS_ALERT_001", normal_alert))
    check("Save INSUFFICIENT REFERENCE alert",
          lambda: store.save_alert("OBS_ALERT_002", insufficient_alert))

    def verify_load():
        alerts = store.load_alerts(run_id)
        assert len(alerts) == 2, f"Expected 2 alerts, got {len(alerts)}"
    check("Load alerts by run_id", verify_load)

    def verify_filter():
        alerts = store.load_alerts(run_id, status="NORMAL")
        assert len(alerts) == 1
        assert alerts[0]["status"] == "NORMAL"
    check("Filter alerts by status", verify_filter)

    def verify_limit():
        alerts = store.load_alerts(run_id, limit=1)
        assert len(alerts) == 1
    check("Limit results", verify_limit)

    def verify_duplicate():
        try:
            store.save_alert("OBS_ALERT_001", normal_alert)
        except Exception:
            return
        raise AssertionError("Duplicate alert was accepted")
    check("Reject duplicate alert", verify_duplicate)

    def verify_invalid_status():
        invalid = dict(normal_alert)
        invalid["status"] = "INVALID"
        try:
            store.save_alert("OBS_ALERT_001", invalid)
        except Exception:
            return
        raise AssertionError("Invalid status was accepted")
    check("Reject invalid alert status", verify_invalid_status)

    def verify_fk():
        try:
            store.save_alert("OBS_DOES_NOT_EXIST", normal_alert)
        except Exception:
            return
        raise AssertionError("Alert for nonexistent observation was accepted")
    check("Foreign key protection", verify_fk)

    store.close()

    # Persistence after closing and reopening the database
    reopened = StateStore(db, STATE_DIR / "schema.sql")
    reopened.initialize()

    def verify_reopen():
        alerts = reopened.load_alerts(run_id)
        assert len(alerts) == 2
    check("Persistence after reopen", verify_reopen)

    reopened.close()

print("\n" + "=" * 55)
print(f"ALERT PERSISTENCE TESTS: {passed} PASS | {failed} FAIL")
print("=" * 55)

if failed:
    sys.exit(1)

print("ALL ALERT PERSISTENCE TESTS PASSED")



