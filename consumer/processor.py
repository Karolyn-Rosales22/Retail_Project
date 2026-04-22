import json
import os
import time
from datetime import datetime, timezone

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "retail-events")
INFLUX_URL = os.getenv("INFLUX_URL", "http://influxdb:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "")
INFLUX_ORG = os.getenv("INFLUX_ORG", "")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "")

REQUIRED_FIELDS = [
    "store_id",
    "store_name",
    "timestamp",
    "category",
    "units_sold",
    "unit_price",
    "revenue",
    "inventory_after",
]


def validate(event: dict) -> bool:
    if not all(field in event for field in REQUIRED_FIELDS):
        return False
    if event["units_sold"] <= 0:
        return False
    if event["unit_price"] <= 0 or event["revenue"] < 0:
        return False
    return True


def transform(event: dict) -> dict:
    event["expected_revenue"] = round(event["units_sold"] * event["unit_price"], 2)
    event["revenue_gap"] = round(event["revenue"] - event["expected_revenue"], 2)
    event["inventory_status"] = (
        "low_stock" if event["inventory_after"] <= 10 else "healthy_stock"
    )
    event["sales_band"] = "high" if event["revenue"] >= 1200 else "normal"
    event["alert"] = "yes" if event["inventory_status"] == "low_stock" or event["sales_band"] == "high" else "no"
    return event


def to_influx_point(event: dict) -> Point:
    event_time = datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00"))
    return (
        Point("retail_metrics")
        .tag("store_id", event["store_id"])
        .tag("store_name", event["store_name"])
        .tag("category", event["category"])
        .tag("payment_method", event.get("payment_method", "unknown"))
        .tag("inventory_status", event["inventory_status"])
        .tag("sales_band", event["sales_band"])
        .tag("alert", event["alert"])
        .field("units_sold", int(event["units_sold"]))
        .field("unit_price", float(event["unit_price"]))
        .field("revenue", float(event["revenue"]))
        .field("expected_revenue", float(event["expected_revenue"]))
        .field("inventory_after", int(event["inventory_after"]))
        .field("revenue_gap", float(event["revenue_gap"]))
        .time(event_time.astimezone(timezone.utc), WritePrecision.NS)
    )


def connect_kafka() -> KafkaConsumer:
    while True:
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
                group_id="retail-processor-group",
                auto_offset_reset="latest",
            )
            print("[CONSUMER] Connected to Kafka")
            return consumer
        except NoBrokersAvailable:
            print("[CONSUMER] Waiting for Kafka...")
            time.sleep(5)


def connect_influx():
    while True:
        try:
            client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
            client.ping()
            print("[CONSUMER] Connected to InfluxDB")
            return client.write_api(write_options=SYNCHRONOUS)
        except Exception as exc:
            print(f"[CONSUMER] Waiting for InfluxDB... ({exc})")
            time.sleep(5)


def main() -> None:
    consumer = connect_kafka()
    write_api = connect_influx()
    processed = 0

    for message in consumer:
        event = message.value
        if not validate(event):
            print(f"[CONSUMER] Discarded invalid event: {event}")
            continue

        event = transform(event)
        write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=to_influx_point(event))
        processed += 1
        print(
            f"[{processed}] {event['store_id']} | revenue=${event['revenue']} | "
            f"inventory={event['inventory_after']} | alert={event['alert']}"
        )


if __name__ == "__main__":
    main()
