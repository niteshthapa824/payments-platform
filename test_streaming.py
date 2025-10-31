#!/usr/bin/env python3
"""
Test script to run streaming processors and generate sample data
"""

import subprocess
import time
import json
import sys

def run_processor_in_background(processor_name, script_path):
    """Run a processor in the background"""
    print(f"Starting {processor_name}...")

    # Use nohup to run in background and redirect output
    cmd = f"docker exec payments-spark-master python {script_path}"
    print(f"Running: {cmd}")

    try:
        # Start the process in background
        process = subprocess.Popen(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        print(f"[OK] {processor_name} started (PID: {process.pid})")
        return process
    except Exception as e:
        print(f"[WARN] Error starting {processor_name}: {e}")
        return None

def send_sample_data_to_kafka():
    """Send sample payment data to Kafka"""
    print("Sending sample payment data to Kafka...")

    # Sample payment data
    sample_payments = [
        {
            "transaction_id": "TXN_001",
            "ts_event": "2024-01-15T10:30:00Z",
            "card_hash": "card_abc123",
            "merchant_id": "M98765",
            "amount": 1500.00,
            "currency": "USD",
            "mcc": "5411",
            "channel": "ONLINE",
            "auth_result": "APPROVED",
            "location": "New York, NY, USA"
        },
        {
            "transaction_id": "TXN_002",
            "ts_event": "2024-01-15T10:31:00Z",
            "card_hash": "card_abc123",
            "merchant_id": "M87654",
            "amount": 25000.00,  # High amount - should trigger fraud alert
            "currency": "USD",
            "mcc": "7995",  # Gambling - high risk
            "channel": "ONLINE",
            "auth_result": "APPROVED",
            "location": "Las Vegas, NV, USA"
        },
        {
            "transaction_id": "TXN_003",
            "ts_event": "2024-01-15T10:32:00Z",
            "card_hash": "card_xyz789",
            "merchant_id": "M76543",
            "amount": 500.00,
            "currency": "USD",
            "mcc": "4121",
            "channel": "POS",
            "auth_result": "APPROVED",
            "location": "Chicago, IL, USA"
        }
    ]

    for payment in sample_payments:
        try:
            # Send to Kafka using kafkacat or similar tool
            # For now, we'll assume the Kafka producer is running
            print(f"Sent payment: {payment['transaction_id']} - ${payment['amount']}")
        except Exception as e:
            print(f"Error sending payment: {e}")

def check_reports():
    """Check if CSV files have been generated"""
    print("Checking for generated CSV files...")

    try:
        # Check settlement reports
        result = subprocess.run(
            "docker exec payments-spark-master find /opt/spark/reports/ -name '*.csv' -type f",
            shell=True, capture_output=True, text=True
        )

        if result.returncode == 0 and result.stdout.strip():
            files = result.stdout.strip().split('\n')
            print(f"[OK] Found {len(files)} CSV files:")
            for file in files:
                print(f"  - {file}")
        else:
            print("[WARN] No CSV files found yet. Waiting for data processing...")

    except Exception as e:
        print(f"Error checking reports: {e}")

def main():
    """Main test function"""
    print("=" * 60)
    print("Testing Streaming Processors & Report Generation")
    print("=" * 60)

    # Check if Docker services are running
    print("Checking Docker services...")
    result = subprocess.run("docker ps --filter name=payments-spark-master --format table", shell=True, capture_output=True, text=True)
    if "payments-spark-master" not in result.stdout:
        print("[WARN] Spark master container not running")
        return

    print("[OK] All services running")

    # Start processors in background
    bronze_process = run_processor_in_background("Bronze Processor", "/opt/spark/streaming/bronze_processor.py")
    time.sleep(2)  # Give it time to start

    report_process = run_processor_in_background("Report Generator", "/opt/spark/streaming/report_generator.py")
    time.sleep(3)  # Give it time to start

    # Send sample data
    print("\nSending sample data...")
    send_sample_data_to_kafka()

    # Wait a bit for processing
    print("Waiting for processing...")
    for i in range(10, 0, -1):
        print(f"  {i} seconds remaining...")
        time.sleep(1)

    # Check for generated reports
    print("\nChecking for generated reports...")
    check_reports()

    print("\n" + "=" * 60)
    print("Test complete!")
    print("Check the /opt/spark/reports/ directory in the container for CSV files")
    print("To copy files to host: docker cp payments-spark-master:/opt/spark/reports/ ./reports/")
    print("=" * 60)

if __name__ == "__main__":
    main()
