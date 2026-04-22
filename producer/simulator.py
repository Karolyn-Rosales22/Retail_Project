import json
import os
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "retail-events")
INTERVAL_SEC = 2

STORES = [
    {"store_id": "MER-01", "store_name": "Merida Centro"},
    {"store_id": "MER-02", "store_name": "Norte Plaza"},
    {"store_id": "MER-03", "store_name": "La Isla"},
    {"store_id": "MER-04", "store_name": "Altabrisa"},
]

CATEGORIES = ["electronics", "groceries", "fashion", "home"]
PAYMENT_METHODS = ["cash", "card", "transfer"]


def generate_event(store: dict) -> dict:
    category = random.choice(CATEGORIES)
    units_sold = random.randint(1, 12)
    unit_price = round(random.uniform(8, 420), 2)
    inventory_before = random.randint(5, 140)
    revenue = round(units_sold * unit_price, 2)
    inventory_after = max(0, inventory_before - units_sold)

    return {
        "store_id": store["store_id"],
        "store_name": store["store_name"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "category": category,
        "payment_method": random.choice(PAYMENT_METHODS),
        "units_sold": units_sold,
        "unit_price": unit_price,
        "revenue": revenue,
        "inventory_before": inventory_before,
        "inventory_after": inventory_after,
    }


def connect() -> KafkaProducer:
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                key_serializer=lambda key: key.encode("utf-8"),
                acks="all",
                retries=3,
            )
            print(f"[PRODUCER] Connected to {KAFKA_BROKER}")
            return producer
        except NoBrokersAvailable:
            print("[PRODUCER] Waiting for Kafka...")
            time.sleep(5)


def main() -> None:
    producer = connect()
    print(f"[PRODUCER] Sending retail events to '{TOPIC}' every {INTERVAL_SEC}s")
    while True:
        for store in STORES:
            event = generate_event(store)
            producer.send(TOPIC, key=store["store_id"], value=event)
            print(
                f"  -> {event['store_id']} | {event['category']} | "
                f"revenue=${event['revenue']} | inventory={event['inventory_after']}"
            )
        producer.flush()
        time.sleep(INTERVAL_SEC)


if __name__ == "__main__":
    main()
