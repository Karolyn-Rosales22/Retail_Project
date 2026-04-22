# Real-Time Retail Streaming Pipeline

This project implements a live data pipeline for simulated retail events using Docker, Kafka, Python, InfluxDB, and a Plotly Dash dashboard.

## Domain

The domain is retail analytics. The producer simulates sales events from four stores in Merida. Each event contains the store, category, units sold, unit price, revenue, and remaining inventory.

## Architecture

Producer -> Kafka -> Consumer -> InfluxDB -> Dash dashboard

## JSON schema

Each event includes these fields:

```json
{
  "store_id": "MER-01",
  "store_name": "Merida Centro",
  "timestamp": "2026-04-22T10:00:00+00:00",
  "category": "electronics",
  "payment_method": "card",
  "units_sold": 4,
  "unit_price": 199.99,
  "revenue": 799.96,
  "inventory_before": 20,
  "inventory_after": 16
}
```

## ETL decision

The consumer validates required fields and rejects broken events. Then it creates computed fields:

- `expected_revenue`
- `revenue_gap`
- `inventory_status`
- `sales_band`
- `alert`

An alert is triggered when inventory is low (`inventory_after <= 10`) or revenue is unusually high (`revenue >= 1200`).

## Dashboard charts

The dashboard updates every 5 seconds and includes 3 different chart types:

1. Bar chart: latest revenue by store
2. Pie chart: revenue share by category
3. Line chart: revenue trend for the selected store

## How to run

From the project root:

```bash
docker compose up --build
```

Then open:

```text
http://localhost:8050
```

## Verification

Check running containers:

```bash
docker ps --format "table {{.Names}}\t{{.Status}}"
```

See producer logs:

```bash
docker logs producer | tail -20
```

See consumer logs:

```bash
docker logs consumer | tail -20
```

List Kafka topics:

```bash
docker exec -it kafka kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Check InfluxDB data:

```bash
docker exec -it influxdb influx query \
  --org upy \
  --token retail-secret-token \
  'from(bucket:"retail_live") |> range(start:-2m) |> count()'
```

## Presentation script guide

Explain the retail domain first. Then show the JSON schema. After that, explain that the producer simulates the stream, Kafka transports the messages, the consumer validates and enriches them, InfluxDB stores the processed metrics, and Dash visualizes them live.

Your ETL explanation can focus on the low-stock alert because it is simple, visible, and easy to defend.
