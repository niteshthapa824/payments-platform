#!/usr/bin/env python3
"""
Kafka Producer for Simulated Payment Events
Generates realistic payment transaction data and publishes to Kafka topic 'payments.raw'
"""

import json
import random
import time
import uuid
from datetime import datetime, timedelta
from typing import Dict, List

from confluent_kafka import Producer
from faker import Faker

# Initialize Faker for generating realistic data
fake = Faker()

# Kafka configuration
KAFKA_CONFIG = {
    'bootstrap.servers': 'kafka:29092',
    'client.id': 'payments-producer'
}

# Sample data pools for realistic generation
MERCHANTS = [
    {"id": "M98765", "name": "Amazon", "category": "Online Retail"},
    {"id": "M87654", "name": "Walmart", "category": "Retail"},
    {"id": "M76543", "name": "Uber", "category": "Transportation"},
    {"id": "M65432", "name": "Starbucks", "category": "Food & Beverage"},
    {"id": "M54321", "name": "Netflix", "category": "Entertainment"},
    {"id": "M43210", "name": "Shell", "category": "Gas Station"},
    {"id": "M32109", "name": "CVS Pharmacy", "category": "Healthcare"},
    {"id": "M21098", "name": "Target", "category": "Retail"}
]

LOCATIONS = [
    "New York, USA", "Los Angeles, USA", "Chicago, USA", "Houston, USA",
    "Phoenix, USA", "Philadelphia, USA", "San Antonio, USA", "San Diego, USA",
    "Dallas, USA", "San Jose, USA", "Austin, USA", "Jacksonville, USA",
    "London, UK", "Toronto, Canada", "Sydney, Australia"
]

CURRENCIES = ["USD", "EUR", "GBP", "CAD", "AUD"]
MCC_CODES = ["5411", "5814", "5912", "5942", "5999", "7011", "7299", "7399"]
CHANNELS = ["POS", "ONLINE", "MOBILE", "ATM"]
AUTH_RESULTS = ["APPROVED", "DECLINED", "PENDING"]

# Fraud indicators for realistic anomaly generation
BLACKLISTED_MERCHANTS = ["M99999", "M88888"]  # These will be randomly assigned
HIGH_RISK_COUNTRIES = ["Nigeria", "Iran", "North Korea"]

class PaymentEventGenerator:
    """Generates realistic payment events with fraud patterns"""

    def __init__(self):
        self.producer = Producer(KAFKA_CONFIG)
        self.fraud_probability = 0.05  # 5% fraud rate

    def generate_card_hash(self) -> str:
        """Generate a realistic card hash"""
        return fake.sha256()[:16]

    def generate_amount(self, is_fraud: bool = False) -> float:
        """Generate transaction amount, higher for fraud"""
        if is_fraud:
            # Fraud transactions tend to be higher amounts
            return round(random.uniform(500, 5000), 2)
        else:
            # Normal transactions
            return round(random.uniform(1, 1000), 2)

    def generate_timestamp(self) -> str:
        """Generate ISO timestamp"""
        # Random time within last 24 hours
        random_hours = random.randint(0, 24)
        random_minutes = random.randint(0, 60)
        random_seconds = random.randint(0, 60)

        timestamp = datetime.utcnow() - timedelta(
            hours=random_hours,
            minutes=random_minutes,
            seconds=random_seconds
        )

        return timestamp.strftime('%Y-%m-%dT%H:%M:%SZ')

    def is_fraudulent(self) -> bool:
        """Determine if transaction should be fraudulent"""
        return random.random() < self.fraud_probability

    def generate_merchant_id(self, is_fraud: bool = False) -> str:
        """Generate merchant ID, sometimes blacklisted for fraud"""
        if is_fraud and random.random() < 0.3:
            return random.choice(BLACKLISTED_MERCHANTS)
        return random.choice(MERCHANTS)["id"]

    def generate_location(self, is_fraud: bool = False) -> str:
        """Generate location, sometimes high-risk for fraud"""
        if is_fraud and random.random() < 0.2:
            # Generate location in high-risk country
            return f"Lagos, {random.choice(HIGH_RISK_COUNTRIES)}"
        return random.choice(LOCATIONS)

    def generate_payment_event(self) -> Dict:
        """Generate a complete payment event"""
        is_fraud = self.is_fraudulent()

        event = {
            "transaction_id": f"TXN{uuid.uuid4().hex[:9].upper()}",
            "ts_event": self.generate_timestamp(),
            "card_hash": self.generate_card_hash(),
            "merchant_id": self.generate_merchant_id(is_fraud),
            "amount": self.generate_amount(is_fraud),
            "currency": random.choice(CURRENCIES),
            "mcc": random.choice(MCC_CODES),
            "channel": random.choice(CHANNELS),
            "auth_result": random.choice(AUTH_RESULTS),
            "location": self.generate_location(is_fraud)
        }

        return event

    def delivery_report(self, err, msg):
        """Callback for message delivery report"""
        if err is not None:
            print(f'Message delivery failed: {err}')
        else:
            print(f'Message delivered to {msg.topic()} [{msg.partition()}]')

    def produce_events(self, num_events: int = 100, delay: float = 1.0):
        """Produce payment events to Kafka"""
        print(f"Starting to produce {num_events} payment events...")

        for i in range(num_events):
            event = self.generate_payment_event()

            # Convert to JSON and produce to Kafka
            event_json = json.dumps(event)

            self.producer.produce(
                topic='payments.raw',
                value=event_json,
                callback=self.delivery_report
            )

            print(f"Produced event {i+1}: {event['transaction_id']} - ${event['amount']} {event['currency']}")

            # Flush to ensure delivery
            self.producer.flush()

            # Small delay between events
            time.sleep(delay)

        print("Finished producing events")

    def produce_continuous(self, events_per_minute: int = 60):
        """Produce events continuously at specified rate"""
        print(f"Starting continuous production at {events_per_minute} events per minute...")

        delay = 60.0 / events_per_minute  # Delay between events

        try:
            while True:
                event = self.generate_payment_event()
                event_json = json.dumps(event)

                self.producer.produce(
                    topic='payments.raw',
                    value=event_json,
                    callback=self.delivery_report
                )

                print(f"Produced: {event['transaction_id']} - ${event['amount']} {event['currency']}")

                self.producer.flush()
                time.sleep(delay)

        except KeyboardInterrupt:
            print("Stopping continuous production...")
            self.producer.flush()

def main():
    """Main function"""
    generator = PaymentEventGenerator()

    import sys

    if len(sys.argv) > 1:
        if sys.argv[1] == "continuous":
            events_per_minute = int(sys.argv[2]) if len(sys.argv) > 2 else 60
            generator.produce_continuous(events_per_minute)
        else:
            num_events = int(sys.argv[1])
            delay = float(sys.argv[2]) if len(sys.argv) > 2 else 1.0
            generator.produce_events(num_events, delay)
    else:
        # Default: produce 10 events with 1 second delay
        generator.produce_events(10, 1.0)

if __name__ == "__main__":
    main()
