"""
Step 1: data source -> Kafka.

Pretends to be a live football feed: reads the CSV row by row and sends every
row, unchanged, as one JSON message to the Kafka topic `football_raw`.

Run:  docker compose run --rm producer        (200 events per second)
      docker compose run --rm producer 20     (slower, nicer to watch)
"""

import csv
import json
import sys
import time

from kafka import KafkaProducer

events_per_second = float(sys.argv[1]) if len(sys.argv) > 1 else 200

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda row: json.dumps(row).encode("utf-8"),   # dict -> JSON bytes
)

sent = 0
with open("/data/football_events.csv", newline="", encoding="utf-8") as f:
    for row in csv.DictReader(f):
        producer.send("football_raw", row)
        sent += 1
        if sent % 1000 == 0:
            print(f"sent {sent} events")
        time.sleep(1 / events_per_second)

producer.flush()     # wait until Kafka has received everything
print(f"done: {sent} events sent to topic football_raw")
