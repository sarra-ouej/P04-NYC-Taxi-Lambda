# ============================================================
# P04 KAFKA CONSUMER CONFIGURATION
# ============================================================

# Kafka connection
BOOTSTRAP_SERVERS = "localhost:9092"

# Main production topic
TOPIC_NAME = "taxi-trips"

# Consumer group
GROUP_ID = "p04-streaming-consumer"

# ------------------------------------------------------------
# OFFSET MANAGEMENT
# ------------------------------------------------------------

# If the group has no committed offset, start from the beginning.
AUTO_OFFSET_RESET = "earliest"

# Manual offset management
ENABLE_AUTO_COMMIT = False

# ------------------------------------------------------------
# CONSUMER PERFORMANCE
# ------------------------------------------------------------

# Maximum records returned per poll
MAX_POLL_RECORDS = 500

# Maximum time between poll calls
MAX_POLL_INTERVAL_MS = 300000

# Session timeout
SESSION_TIMEOUT_MS = 30000

# Heartbeat interval
HEARTBEAT_INTERVAL_MS = 10000

# ------------------------------------------------------------
# POLLING
# ------------------------------------------------------------

POLL_TIMEOUT_MS = 1000

# ------------------------------------------------------------
# DATA VALIDATION
# ------------------------------------------------------------

REQUIRED_FIELDS = [
    "event_id",
    "pickup_datetime",
    "dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_duration_seconds",
    "trip_distance",
]