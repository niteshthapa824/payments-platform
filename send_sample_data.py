#!/usr/bin/env python3
"""Simple utility to push deterministic test events into Kafka."""
import json
import sys
import time
from datetime import datetime

from kafka import KafkaProducer

BROKER = sys.argv[1] if len(sys.argv) > 1 else "localhost:9092"
TOPIC = sys.argv[2] if len(sys.argv) > 2 else "payments.raw"
EVENT_COUNT = int(sys.argv[3]) if len(sys.argv) > 3 else 20

producer = KafkaProducer(bootstrap_servers=[BROKER])
now = datetime.utcnow()
print(f"Sending {EVENT_COUNT} events to {TOPIC} via {BROKER}")

for idx in range(EVENT_COUNT):
    payload = {
        "transaction_id": f"UNITTEST_{now.strftime('%Y%m%d%H%M%S')}_{idx}",
        "ts_event": (now).strftime('%Y-%m-%dT%H:%M:%SZ'),
        "card_hash": f"test_card_{idx % 5}",
        "merchant_id": f"MTEST{idx % 4:03d}",
        "amount": float(250 + idx * 42),
        "currency": "USD",
        "mcc": "5411",
        "channel": "ONLINE" if idx % 2 == 0 else "POS",
        "auth_result": "APPROVED" if idx % 7 != 0 else "DECLINED",
        "location": "New York, USA",
    }
    producer.send(TOPIC, json.dumps(payload).encode("utf-8"))
    producer.flush()
    print(" ->", payload["transaction_id"])
    time.sleep(0.1)

producer.close()
print("Done.")
