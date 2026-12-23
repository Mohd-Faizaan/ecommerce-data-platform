import argparse
import os
import signal
from urllib.request import urlopen
from kafka import KafkaProducer
from faker import Faker
import json
import random
import time
from datetime import datetime, timezone

fake = Faker("en_IN")


def wait_for_stream():
    """Also handles Docker Desktop starting the project group in arbitrary order."""
    url = os.getenv("STREAM_READY_URL")
    while url:
        try:
            with urlopen(url, timeout=3) as response:
                if response.status == 200:
                    return
        except OSError:
            pass
        print("Waiting for the Spark clickstream queries...")
        time.sleep(5)


def stop_producer(signum, frame):
    raise SystemExit(0)

EVENT_TYPES = ["page_view", "search", "add_to_cart", "remove_from_cart", "checkout_start", "purchase"]
PAGES = ["/home", "/product/123", "/product/456", "/cart", "/checkout", "/search", "/category/electronics"]

def generate_event():
    return {
        "event_id": fake.uuid4(),
        "session_id": fake.uuid4(),
        "customer_id": random.randint(1, 1000),  # matches customer_id range from Step 1
        "event_type": random.choices(
            EVENT_TYPES,
            weights=[50, 15, 15, 5, 10, 5]  # page_view most common, purchase rarest
        )[0],
        "page_url": random.choice(PAGES),
        "device": random.choice(["mobile", "desktop", "tablet"]),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, help="Send a finite number of demo events")
    args = parser.parse_args()
    if args.count is not None and args.count < 1:
        parser.error("--count must be positive")
    signal.signal(signal.SIGTERM, stop_producer)
    wait_for_stream()
    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print("Starting clickstream producer.")
    sent = 0
    try:
        while args.count is None or sent < args.count:
            if sent and sent % 5 == 0:
                wait_for_stream()
            event = generate_event()
            producer.send("clickstream-events", value=event).get(timeout=15)
            sent += 1
            print(f"Sent: {event['event_type']} | customer_id={event['customer_id']}")
            time.sleep(random.uniform(1, 3))
    except KeyboardInterrupt:
        print("\nStopped producer.")
    finally:
        producer.close()
