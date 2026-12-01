
"""
P04 - Kafka Producer Configuration
NYC Taxi Yellow Trip Replay - March 2025
"""

# =========================
# KAFKA CONNECTION
# =========================

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "taxi-trips"


# =========================
# DATASET
# =========================

CSV_FILE_PATH = (
    r"C:\P04\data\processed\test\march\march_replay.csv"
)


# =========================
# REPLAY CONFIGURATION
# =========================

# Replay mode: FAST or PACED
REPLAY_MODE = "FAST"

# Replay speed multiplier
# 1.0 = real-time
# 10.0 = 10 times faster
# 100.0 = 100 times faster
REPLAY_SPEED = 100.0

# Delay between events is calculated from event-time differences
# and divided by REPLAY_SPEED in PACED mode.

# Maximum delay between two events in seconds.
# Prevent excessively long waits due to time gaps.
MAX_REPLAY_DELAY_SECONDS = 5.0


# =========================
# PRODUCER PERFORMANCE
# =========================

ACKS = "all"
RETRIES = 5
COMPRESSION_TYPE = "gzip"

LINGER_MS = 10
BATCH_SIZE = 32768

BUFFER_MEMORY = 33554432  # 32 MB


# =========================
# MESSAGE CONFIGURATION
# =========================

ENCODING = "utf-8"

# Kafka key will be based on PULocationID.
PARTITION_KEY_FIELD = "PULocationID"


# =========================
# LOGGING
# =========================

LOG_EVERY_N_EVENTS = 10000
