
import boto3
import json
import time
import random
from datetime import datetime, timezone
from uuid import uuid4

BUCKET = "spotify-data-lake-tanu-2026"

s3 = boto3.client("s3")

def generate_stream_event():

    return {
        "event_id": str(uuid4()),
        "user_id": random.randint(1, 500),
        "track_id": random.randint(1, 500),
        "device_type": random.choice([
            "Mobile",
            "Desktop",
            "Tablet",
            "Smart Speaker"
        ]),
        "listen_duration": random.randint(30, 300),
        "stream_timestamp": datetime.now(
            timezone.utc
        ).isoformat()
    }


print("Starting Spotify real-time stream simulation...")
print("Press Ctrl + C to stop.")

try:
    while True:

        events = []

        for _ in range(5):
            events.append(generate_stream_event())

        batch_id = datetime.now(
            timezone.utc
        ).strftime("%Y%m%d_%H%M%S_%f")

        s3.put_object(
            Bucket=BUCKET,
            Key=f"Bronze/realtime/{batch_id}.json",
            Body=json.dumps(events, indent=4),
            ContentType="application/json"
        )

        print(f"Uploaded {len(events)} streaming events")

        time.sleep(5)

except KeyboardInterrupt:
    print("\nReal-time simulation stopped.")
