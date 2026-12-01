from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

events = [
    {"event_id": 1, "pickup_datetime": "2025-03-01T10:00:00", "dropoff_datetime": "2025-03-01T10:15:00", "PULocationID": 161, "DOLocationID": 236, "trip_duration_seconds": 900, "trip_distance": 4.5},
    {"event_id": 2, "pickup_datetime": "2025-03-01T10:00:30", "dropoff_datetime": "2025-03-01T10:18:30", "PULocationID": 161, "DOLocationID": 237, "trip_duration_seconds": 1080, "trip_distance": 5.2},
    {"event_id": 3, "pickup_datetime": "2025-03-01T10:01:00", "dropoff_datetime": "2025-03-01T10:22:00", "PULocationID": 161, "DOLocationID": 238, "trip_duration_seconds": 1260, "trip_distance": 6.1}
]

for event in events:
    producer.send("p04-final-demo2", event)

producer.flush()
producer.close()
print("3 events sent successfully")
