"""P04 Streaming Engine SQLite State Store (Gate 1).

Persistence only: no Kafka consumer, aggregation, watermark, or alert logic.
Schema source: state/schema.sql (the seven-table Gate 1 schema).
"""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Dict, Iterable, Optional, Sequence, Tuple



class StateStoreError(RuntimeError):
    """Base error for StateStore failures."""



class StateStoreValidationError(ValueError):
    """Raised when data passed to StateStore violates its API contract."""



class OffsetRegressionError(StateStoreError):
    """Raised when a durable Kafka next_offset would move backwards."""



class StateStore:
    VALID_REPLAY_MODES = {"FAST", "REAL_TIME", "TEST"}
    VALID_RUN_STATUSES = {"CREATED", "RUNNING", "INTERRUPTED", "COMPLETED", "FAILED"}
    VALID_ENGINE_STATUSES = {
        "INITIALIZED", "RUNNING", "DRAINING", "INTERRUPTED", "COMPLETED", "FAILED"
    }
    VALID_FINALIZATION_REASONS = {"WATERMARK", "END_OF_REPLAY"}
    VALID_DAYS = {
        "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"
    }

    def __init__(self, db_path: str | Path, schema_path: Optional[str | Path] = None):
        self.db_path = Path(db_path)
        self.schema_path = Path(schema_path) if schema_path else Path(__file__).with_name("schema.sql")
        self.connection: Optional[sqlite3.Connection] = None
        self._transaction_open = False



    # --------------------------- lifecycle ---------------------------
    def initialize(self) -> None:
        if self.connection is not None:
            return
        if not self.schema_path.is_file():
            raise FileNotFoundError(f"SQLite schema file not found: {self.schema_path}")
        if str(self.db_path) != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(str(self.db_path), isolation_level=None, timeout=5.0)
        self.connection.row_factory = sqlite3.Row
        try:
            self.connection.execute("PRAGMA foreign_keys = ON")
            self.connection.execute("PRAGMA busy_timeout = 5000")
            self.connection.execute("PRAGMA synchronous = FULL")
            if str(self.db_path) != ":memory:":
                self.connection.execute("PRAGMA journal_mode = WAL")
            self.connection.executescript(self.schema_path.read_text(encoding="utf-8"))
        except Exception:
            self.connection.close()
            self.connection = None
            raise

    def close(self) -> None:
        if self.connection is not None:
            if self._transaction_open:
                self.rollback()
            self.connection.close()
            self.connection = None

    def _conn(self) -> sqlite3.Connection:
        if self.connection is None:
            raise StateStoreError("StateStore is not initialized. Call initialize() first.")
        return self.connection



    # ----------------------- transaction control -----------------------
    def begin_transaction(self) -> None:
        conn = self._conn()
        if self._transaction_open:
            raise StateStoreError("A transaction is already open.")
        conn.execute("BEGIN IMMEDIATE")
        self._transaction_open = True

    def commit(self) -> None:
        if not self._transaction_open:
            raise StateStoreError("No transaction is open to commit.")
        try:
            self._conn().execute("COMMIT")
        finally:
            self._transaction_open = False

    def rollback(self) -> None:
        if not self._transaction_open:
            return
        try:
            self._conn().execute("ROLLBACK")
        finally:
            self._transaction_open = False

    def _execute(self, sql: str, params: Sequence[Any] = ()) -> sqlite3.Cursor:
        return self._conn().execute(sql, params)



    # -------------------------- validation --------------------------
    @staticmethod
    def _required_text(value: Any, field: str) -> str:
        if not isinstance(value, str) or not value.strip():
            raise StateStoreValidationError(f"{field} must be a non-empty string.")
        return value.strip()



    @staticmethod
    def _nonnegative_int(value: Any, field: str) -> int:
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise StateStoreValidationError(f"{field} must be a non-negative integer.")
        return value



    @staticmethod
    def _positive_int(value: Any, field: str) -> int:
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise StateStoreValidationError(f"{field} must be a positive integer.")
        return value



    @staticmethod
    def _decimal_text(value: Any, field: str, *, allow_zero: bool = True) -> str:
        if isinstance(value, bool):
            raise StateStoreValidationError(f"{field} must be a Decimal-compatible numeric value.")
        try:
            decimal_value = value if isinstance(value, Decimal) else Decimal(str(value))
        except (InvalidOperation, ValueError, TypeError):
            raise StateStoreValidationError(f"{field} is not a valid decimal value.") from None
        if not decimal_value.is_finite() or decimal_value < 0 or (not allow_zero and decimal_value == 0):
            raise StateStoreValidationError(f"{field} must be finite and {'non-negative' if allow_zero else 'positive'}.")
        return str(decimal_value)



    @staticmethod
    def _timestamp(value: Any, field: str, *, nullable: bool = True) -> Optional[str]:
        if value is None and nullable:
            return None
        if not isinstance(value, str) or not value.strip():
            raise StateStoreValidationError(f"{field} must be a non-empty ISO-8601 string.")
        try:
            datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            raise StateStoreValidationError(f"{field} is not valid ISO-8601: {value!r}") from None
        return value.strip()



    @staticmethod
    def _row_to_dict(row: Optional[sqlite3.Row]) -> Optional[Dict[str, Any]]:
        return dict(row) if row is not None else None



    # ----------------------------- runs -----------------------------
    def create_run(
        self,
        *,
        run_id: str,
        source_file: str,
        dataset_period: str,
        replay_mode: str,
        status: str = "CREATED",
        started_at: Optional[str] = None,
        expected_count: Optional[int] = None,
    ) -> None:
        run_id = self._required_text(run_id, "run_id")
        source_file = self._required_text(source_file, "source_file")
        dataset_period = self._required_text(dataset_period, "dataset_period")
        if replay_mode not in self.VALID_REPLAY_MODES:
            raise StateStoreValidationError(f"Invalid replay_mode: {replay_mode}")
        if status not in self.VALID_RUN_STATUSES:
            raise StateStoreValidationError(f"Invalid run status: {status}")
        started_at = self._timestamp(started_at, "started_at")
        if expected_count is not None:
            expected_count = self._nonnegative_int(expected_count, "expected_count")
        own_transaction = not self._transaction_open
        if own_transaction:
            self.begin_transaction()
        try:
            self._execute(
                """INSERT INTO replay_metadata
                   (run_id, source_file, dataset_period, replay_mode, status, started_at, expected_count)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (run_id, source_file, dataset_period, replay_mode, status, started_at, expected_count),
            )
            self._execute(
                """INSERT INTO streaming_state (run_id, replay_mode, engine_status)
                   VALUES (?, ?, 'INITIALIZED')""",
                (run_id, replay_mode),
            )
            if own_transaction:
                self.commit()
        except Exception:
            if own_transaction:
                self.rollback()
            raise

    def update_run_status(
        self, run_id: str, status: str, *, started_at: Optional[str] = None, ended_at: Optional[str] = None
    ) -> None:
        if status not in self.VALID_RUN_STATUSES:
            raise StateStoreValidationError(f"Invalid run status: {status}")
        started_at = self._timestamp(started_at, "started_at")
        ended_at = self._timestamp(ended_at, "ended_at")
        cur = self._execute(
            """UPDATE replay_metadata SET status = ?,
               started_at = COALESCE(?, started_at), ended_at = ?, updated_at = CURRENT_TIMESTAMP
               WHERE run_id = ?""",
            (status, started_at, ended_at, run_id),
        )
        if cur.rowcount != 1:
            raise StateStoreError(f"Replay run not found: {run_id}")

    def get_run_summary(self, run_id: str) -> Dict[str, Any]:
        row = self._execute("SELECT * FROM replay_metadata WHERE run_id = ?", (run_id,)).fetchone()
        if row is None:
            raise StateStoreError(f"Replay run not found: {run_id}")
        result = dict(row)
        state = self.load_streaming_state(run_id)
        result["streaming_state"] = state
        result["active_windows_count"] = self._execute(
            "SELECT COUNT(*) FROM active_windows WHERE run_id = ?", (run_id,)
        ).fetchone()[0]
        result["observations_count"] = self._execute(
            "SELECT COUNT(*) FROM observations WHERE run_id = ?", (run_id,)
        ).fetchone()[0]
        result["late_events_count"] = self._execute(
            "SELECT COUNT(*) FROM late_events WHERE run_id = ?", (run_id,)
        ).fetchone()[0]
        return result



    # ------------------------- active windows -------------------------
    def save_active_window(self, window: Dict[str, Any]) -> None:
        required = (
            "run_id", "pu_location_id", "window_date", "window_hour", "window_start", "window_end", "count",
            "sum_duration", "sum_distance"
        )
        missing = [key for key in required if key not in window]
        if missing:
            raise StateStoreValidationError(f"Active window missing fields: {missing}")
        run_id = self._required_text(window["run_id"], "run_id")
        pu = self._positive_int(window["pu_location_id"], "pu_location_id")
        date = self._required_text(window["window_date"], "window_date")
        hour = window["window_hour"]
        if isinstance(hour, bool) or not isinstance(hour, int) or not 0 <= hour <= 23:
            raise StateStoreValidationError("window_hour must be an integer from 0 to 23.")
        start = self._timestamp(window["window_start"], "window_start", nullable=False)
        end = self._timestamp(window["window_end"], "window_end", nullable=False)
        if start >= end:
            raise StateStoreValidationError("window_start must be earlier than window_end.")
        count = self._nonnegative_int(window["count"], "count")
        duration = self._decimal_text(window["sum_duration"], "sum_duration")
        distance = self._decimal_text(window["sum_distance"], "sum_distance")
        min_time = self._timestamp(window.get("min_event_time"), "min_event_time")
        max_time = self._timestamp(window.get("max_event_time"), "max_event_time")
        if count == 0 and (Decimal(duration) != 0 or Decimal(distance) != 0):
            raise StateStoreValidationError("Empty active window must have zero duration and distance sums.")
        if min_time and max_time and min_time > max_time:
            raise StateStoreValidationError("min_event_time cannot be later than max_event_time.")
        self._execute(
            """INSERT INTO active_windows
               (run_id, pu_location_id, window_date, window_hour, window_start, window_end,
                count, sum_duration, sum_distance, min_event_time, max_event_time, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
               ON CONFLICT(run_id, pu_location_id, window_date, window_hour) DO UPDATE SET
                window_start=excluded.window_start, window_end=excluded.window_end,
                count=excluded.count, sum_duration=excluded.sum_duration, sum_distance=excluded.sum_distance,
                min_event_time=excluded.min_event_time, max_event_time=excluded.max_event_time,
                updated_at=CURRENT_TIMESTAMP""",
            (run_id, pu, date, hour, start, end, count, duration, distance, min_time, max_time),
        )

    def load_active_windows(self, run_id: str) -> list[Dict[str, Any]]:
        rows = self._execute(
            "SELECT * FROM active_windows WHERE run_id = ? ORDER BY window_start, pu_location_id", (run_id,)
        ).fetchall()
        result = [dict(row) for row in rows]
        for row in result:
            row["sum_duration"] = Decimal(row["sum_duration"])
            row["sum_distance"] = Decimal(row["sum_distance"])
        return result

    def delete_active_window(
        self, run_id: str, pu_location_id: int, window_date: str, window_hour: int
    ) -> bool:
        cur = self._execute(
            "DELETE FROM active_windows WHERE run_id = ? AND pu_location_id = ? AND window_date = ? AND window_hour = ?",
            (run_id, pu_location_id, window_date, window_hour),
        )
        return cur.rowcount > 0



    # ------------------------ observations ------------------------
    def save_observation(self, observation: Dict[str, Any]) -> None:
        required = (
            "observation_id", "run_id", "pu_location_id", "window_date", "day_of_week", "window_hour",
            "window_start", "window_end", "count", "sum_duration", "sum_distance", "finalized_at",
            "finalization_reason"
        )
        missing = [key for key in required if key not in observation]
        if missing:
            raise StateStoreValidationError(f"Observation missing fields: {missing}")
        obs_id = self._required_text(observation["observation_id"], "observation_id")
        run_id = self._required_text(observation["run_id"], "run_id")
        pu = self._positive_int(observation["pu_location_id"], "pu_location_id")
        date = self._required_text(observation["window_date"], "window_date")
        day = observation["day_of_week"]
        if day not in self.VALID_DAYS:
            raise StateStoreValidationError(f"Invalid day_of_week: {day}")
        hour = observation["window_hour"]
        if isinstance(hour, bool) or not isinstance(hour, int) or not 0 <= hour <= 23:
            raise StateStoreValidationError("window_hour must be an integer from 0 to 23.")
        start = self._timestamp(observation["window_start"], "window_start", nullable=False)
        end = self._timestamp(observation["window_end"], "window_end", nullable=False)
        if start >= end:
            raise StateStoreValidationError("window_start must be earlier than window_end.")
        count = self._positive_int(observation["count"], "count")
        duration = self._decimal_text(observation["sum_duration"], "sum_duration")
        distance = self._decimal_text(observation["sum_distance"], "sum_distance")
        min_time = self._timestamp(observation.get("min_event_time"), "min_event_time")
        max_time = self._timestamp(observation.get("max_event_time"), "max_event_time")
        finalized_at = self._timestamp(observation["finalized_at"], "finalized_at", nullable=False)
        reason = observation["finalization_reason"]
        if reason not in self.VALID_FINALIZATION_REASONS:
            raise StateStoreValidationError(f"Invalid finalization_reason: {reason}")
        if min_time and max_time and min_time > max_time:
            raise StateStoreValidationError("min_event_time cannot be later than max_event_time.")
        self._execute(
            """INSERT INTO observations
               (observation_id, run_id, pu_location_id, window_date, day_of_week, window_hour,
                window_start, window_end, count, sum_duration, sum_distance, min_event_time,
                max_event_time, finalized_at, finalization_reason)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (obs_id, run_id, pu, date, day, hour, start, end, count, duration, distance,
             min_time, max_time, finalized_at, reason),
        )

    def load_observations(
        self, run_id: str, *, pu_location_id: Optional[int] = None,
        window_date: Optional[str] = None, window_hour: Optional[int] = None,
        limit: Optional[int] = None
    ) -> list[Dict[str, Any]]:
        clauses = ["run_id = ?"]
        params: list[Any] = [run_id]
        if pu_location_id is not None:
            clauses.append("pu_location_id = ?")
            params.append(self._positive_int(pu_location_id, "pu_location_id"))
        if window_date is not None:
            clauses.append("window_date = ?")
            params.append(self._required_text(window_date, "window_date"))
        if window_hour is not None:
            if isinstance(window_hour, bool) or not isinstance(window_hour, int) or not 0 <= window_hour <= 23:
                raise StateStoreValidationError("window_hour must be an integer from 0 to 23.")
            clauses.append("window_hour = ?")
            params.append(window_hour)
        sql = "SELECT * FROM observations WHERE " + " AND ".join(clauses) + " ORDER BY window_start, pu_location_id"
        if limit is not None:
            params.append(self._positive_int(limit, "limit"))
            sql += " LIMIT ?"
        rows = self._execute(sql, params).fetchall()
        result = [dict(row) for row in rows]
        for row in result:
            row["sum_duration"] = Decimal(row["sum_duration"])
            row["sum_distance"] = Decimal(row["sum_distance"])
        return result



    @staticmethod
    def _signed_decimal_text(value: Any, field: str) -> str:
        if isinstance(value, bool):
            raise StateStoreValidationError(f"{field} must be a Decimal-compatible numeric value.")
        try:
            decimal_value = value if isinstance(value, Decimal) else Decimal(str(value))
        except (InvalidOperation, ValueError, TypeError):
            raise StateStoreValidationError(f"{field} is not a valid decimal value.") from None
        if not decimal_value.is_finite():
            raise StateStoreValidationError(f"{field} must be finite.")
        return str(decimal_value)


    # --------------------------- alerts ---------------------------
    def save_alert(self, observation_id: str, alert: Dict[str, Any]) -> None:
        observation_id = self._required_text(observation_id, "observation_id")

        required = (
            "status", "observed", "threshold_percent", "explanation"
        )
        missing = [key for key in required if key not in alert]
        if missing:
            raise StateStoreValidationError(f"Alert missing fields: {missing}")

        status = alert["status"]
        valid_statuses = {
            "NORMAL", "HIGH DEMAND", "INSUFFICIENT REFERENCE"
        }
        if status not in valid_statuses:
            raise StateStoreValidationError(f"Invalid alert status: {status!r}")

        observed = self._decimal_text(alert["observed"], "observed")
        expected = (
            self._decimal_text(alert["expected"], "expected")
            if alert.get("expected") is not None else None
        )
        difference = (
            self._signed_decimal_text(alert["difference"], "difference")
            if alert.get("difference") is not None else None
        )
        score = (
            self._signed_decimal_text(alert["score_percent"], "score_percent")
            if alert.get("score_percent") is not None else None
        )
        threshold = self._decimal_text(
            alert["threshold_percent"], "threshold_percent"
        )
        explanation = self._required_text(alert["explanation"], "explanation")

        self._execute(
            """INSERT INTO alerts
               (observation_id, status, observed, expected, difference,
                score_percent, threshold_percent, explanation)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (observation_id, status, observed, expected, difference,
             score, threshold, explanation),
        )

    def load_alerts(
        self, run_id: str, *, status: Optional[str] = None,
        limit: Optional[int] = None
    ) -> list[Dict[str, Any]]:
        run_id = self._required_text(run_id, "run_id")
        clauses = ["o.run_id = ?"]
        params: list[Any] = [run_id]

        if status is not None:
            valid_statuses = {
                "NORMAL", "HIGH DEMAND", "INSUFFICIENT REFERENCE"
            }
            if status not in valid_statuses:
                raise StateStoreValidationError(f"Invalid alert status: {status!r}")
            clauses.append("a.status = ?")
            params.append(status)

        sql = (
            "SELECT a.* FROM alerts a "
            "JOIN observations o ON o.observation_id = a.observation_id "
            "WHERE " + " AND ".join(clauses) +
            " ORDER BY a.created_at, a.observation_id"
        )

        if limit is not None:
            params.append(self._positive_int(limit, "limit"))
            sql += " LIMIT ?"

        rows = self._execute(sql, params).fetchall()
        return [dict(row) for row in rows]


    # -------------------------- Kafka offsets --------------------------
    def save_offset(self, run_id: str, topic: str, partition_id: int, next_offset: int) -> None:
        run_id = self._required_text(run_id, "run_id")
        topic = self._required_text(topic, "topic")
        partition_id = self._nonnegative_int(partition_id, "partition_id")
        next_offset = self._nonnegative_int(next_offset, "next_offset")
        existing = self._execute(
            "SELECT next_offset FROM kafka_offsets WHERE run_id = ? AND topic = ? AND partition_id = ?",
            (run_id, topic, partition_id),
        ).fetchone()
        if existing is not None and next_offset < existing["next_offset"]:
            raise OffsetRegressionError(
                f"Offset regression refused for {topic}[{partition_id}]: "
                f"durable={existing['next_offset']}, requested={next_offset}."
            )
        self._execute(
            """INSERT INTO kafka_offsets (run_id, topic, partition_id, next_offset, updated_at)
               VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
               ON CONFLICT(run_id, topic, partition_id) DO UPDATE SET
                next_offset=excluded.next_offset, updated_at=CURRENT_TIMESTAMP""",
            (run_id, topic, partition_id, next_offset),
        )

    def load_offsets(self, run_id: str) -> Dict[Tuple[str, int], int]:
        rows = self._execute(
            "SELECT topic, partition_id, next_offset FROM kafka_offsets WHERE run_id = ?", (run_id,)
        ).fetchall()
        return {(row["topic"], row["partition_id"]): row["next_offset"] for row in rows}



    # ------------------------ partition state ------------------------
    def save_partition_state(self, state: Dict[str, Any]) -> None:
        required = ("run_id", "topic", "partition_id", "is_idle")
        missing = [key for key in required if key not in state]
        if missing:
            raise StateStoreValidationError(f"Partition state missing fields: {missing}")
        run_id = self._required_text(state["run_id"], "run_id")
        topic = self._required_text(state["topic"], "topic")
        partition_id = self._nonnegative_int(state["partition_id"], "partition_id")
        max_event = self._timestamp(state.get("max_event_time"), "max_event_time")
        watermark = self._timestamp(state.get("local_watermark"), "local_watermark")
        activity = self._timestamp(state.get("last_activity_at"), "last_activity_at")
        idle = state["is_idle"]
        if not isinstance(idle, bool):
            raise StateStoreValidationError("is_idle must be a bool.")
        self._execute(
            """INSERT INTO partition_state
               (run_id, topic, partition_id, max_event_time, local_watermark, last_activity_at, is_idle, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
               ON CONFLICT(run_id, topic, partition_id) DO UPDATE SET
                max_event_time=excluded.max_event_time, local_watermark=excluded.local_watermark,
                last_activity_at=excluded.last_activity_at, is_idle=excluded.is_idle,
                updated_at=CURRENT_TIMESTAMP""",
            (run_id, topic, partition_id, max_event, watermark, activity, int(idle)),
        )

    def load_partition_states(self, run_id: str) -> list[Dict[str, Any]]:
        rows = self._execute(
            "SELECT * FROM partition_state WHERE run_id = ? ORDER BY topic, partition_id", (run_id,)
        ).fetchall()
        result = [dict(row) for row in rows]
        for row in result:
            row["is_idle"] = bool(row["is_idle"])
        return result



    # ----------------------- streaming state -----------------------
    def save_streaming_state(self, state: Dict[str, Any]) -> None:
        required = ("run_id", "replay_mode", "engine_status")
        missing = [key for key in required if key not in state]
        if missing:
            raise StateStoreValidationError(f"Streaming state missing fields: {missing}")
        run_id = self._required_text(state["run_id"], "run_id")
        mode = state["replay_mode"]
        status = state["engine_status"]
        if mode not in self.VALID_REPLAY_MODES:
            raise StateStoreValidationError(f"Invalid replay_mode: {mode}")
        if status not in self.VALID_ENGINE_STATUSES:
            raise StateStoreValidationError(f"Invalid engine_status: {status}")
        max_event = self._timestamp(state.get("max_event_time"), "max_event_time")
        watermark = self._timestamp(state.get("global_watermark"), "global_watermark")
        checkpoint = self._timestamp(state.get("last_checkpoint_at"), "last_checkpoint_at")
        lateness = state.get("allowed_lateness_seconds", 120)
        self._nonnegative_int(lateness, "allowed_lateness_seconds")
        self._execute(
            """INSERT INTO streaming_state
               (run_id, max_event_time, global_watermark, allowed_lateness_seconds, engine_status,
                replay_mode, last_checkpoint_at, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
               ON CONFLICT(run_id) DO UPDATE SET
                max_event_time=excluded.max_event_time, global_watermark=excluded.global_watermark,
                allowed_lateness_seconds=excluded.allowed_lateness_seconds,
                engine_status=excluded.engine_status, replay_mode=excluded.replay_mode,
                last_checkpoint_at=excluded.last_checkpoint_at, updated_at=CURRENT_TIMESTAMP""",
            (run_id, max_event, watermark, lateness, status, mode, checkpoint),
        )

    def load_streaming_state(self, run_id: str) -> Optional[Dict[str, Any]]:
        row = self._execute("SELECT * FROM streaming_state WHERE run_id = ?", (run_id,)).fetchone()
        return self._row_to_dict(row)



    # -------------------------- late events --------------------------
    def save_late_event(self, event: Dict[str, Any]) -> None:
        required = (
            "run_id", "topic", "partition_id", "kafka_offset", "event_time", "pu_location_id",
            "window_date", "window_hour", "rejection_reason"
        )
        missing = [key for key in required if key not in event]
        if missing:
            raise StateStoreValidationError(f"Late event missing fields: {missing}")
        run_id = self._required_text(event["run_id"], "run_id")
        topic = self._required_text(event["topic"], "topic")
        partition = self._nonnegative_int(event["partition_id"], "partition_id")
        offset = self._nonnegative_int(event["kafka_offset"], "kafka_offset")
        event_time = self._timestamp(event["event_time"], "event_time", nullable=False)
        pu = self._positive_int(event["pu_location_id"], "pu_location_id")
        date = self._required_text(event["window_date"], "window_date")
        hour = event["window_hour"]
        if isinstance(hour, bool) or not isinstance(hour, int) or not 0 <= hour <= 23:
            raise StateStoreValidationError("window_hour must be an integer from 0 to 23.")
        reason = self._required_text(event["rejection_reason"], "rejection_reason")
        event_id = event.get("event_id")
        if event_id is not None:
            event_id = str(event_id)
        self._execute(
            """INSERT INTO late_events
               (run_id, topic, partition_id, kafka_offset, event_id, event_time, pu_location_id,
                window_date, window_hour, rejection_reason)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (run_id, topic, partition, offset, event_id, event_time, pu, date, hour, reason),
        )



    # ----------------------- atomic finalization -----------------------
    def finalize_window(self, window: Dict[str, Any], observation: Dict[str, Any]) -> None:
        """Insert immutable observation and remove active window atomically.

        Uses a transaction when called outside one. If called inside an existing
        batch transaction, both statements participate in that outer transaction.
        """
        own_transaction = not self._transaction_open
        if own_transaction:
            self.begin_transaction()
        try:
            self.save_observation(observation)
            # FINALIZED COUNT SYNC (ATOMIC)
            self._execute(
                "UPDATE replay_metadata SET finalized_count = "
                "(SELECT COUNT(*) FROM observations WHERE run_id = ?), "
                "updated_at = CURRENT_TIMESTAMP WHERE run_id = ?",
                (observation["run_id"], observation["run_id"]),
            )
            removed = self.delete_active_window(
                window["run_id"], window["pu_location_id"], window["window_date"], window["window_hour"]
            )
            if not removed:
                raise StateStoreError("Cannot finalize: active window does not exist in StateStore.")
            if own_transaction:
                self.commit()
        except Exception:
            if own_transaction:
                self.rollback()
            raise



    # -------------------------- utilities --------------------------
    def health_check(self) -> Dict[str, Any]:
        conn = self._conn()
        return {
            "sqlite_version": sqlite3.sqlite_version,
            "integrity_check": conn.execute("PRAGMA integrity_check").fetchone()[0],
            "foreign_keys_enabled": conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1,
            "journal_mode": conn.execute("PRAGMA journal_mode").fetchone()[0],
            "transaction_open": self._transaction_open,
            "db_path": str(self.db_path),
        }

    def __enter__(self) -> "StateStore":
        self.initialize()
        return self



    def __exit__(self, exc_type, exc, traceback) -> None:
        if exc_type is not None and self._transaction_open:
            self.rollback()
        self.close()
