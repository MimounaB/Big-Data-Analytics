
import json
import random
import time
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer

TOPIC = "campus-events"

DEPARTMENTS = ["Computer Science", "Mathematics", "Physics"]

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all"
)

base = datetime.now(timezone.utc).replace(microsecond=0)

events = []

for i in range(100):
    student = f"S{random.randint(100, 999)}"
    event_type = random.choice(["check-in", "open-course", "library-entry"])
    dept = random.choice(DEPARTMENTS)
    seconds = i

    events.append((student, event_type, dept, seconds))
    
    

try:
    for event_id, (student, event_type, dept, seconds) in enumerate(events, 1):
        event_time = base + timedelta(seconds=seconds)

        event = {
            "eventId": event_id,
            "studentId": student,
            "eventType": event_type,
            "department": dept,
            "eventTime": event_time.isoformat()
        }

        producer.send(TOPIC, value=event)
        print("Sent:", event)
        time.sleep(1)

    producer.flush()

finally:
    producer.close()
