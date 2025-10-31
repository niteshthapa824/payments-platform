#!/usr/bin/env python3
"""
Kafka Topic Management Script
Creates necessary topics for the payments data platform
"""

import subprocess
import sys

def create_topics():
    """Create Kafka topics using kafka-topics command"""

    topics = [
        "payments.raw",
        "payments.deadletter"
    ]

    for topic in topics:
        try:
            # Use kafka-topics command to create topic
            cmd = [
                "kafka-topics", "--bootstrap-server", "localhost:9092",
                "--create", "--topic", topic,
                "--partitions", "3", "--replication-factor", "1",
                "--if-not-exists"
            ]

            result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)

            if result.returncode == 0:
                print(f"Topic '{topic}' created successfully")
            elif "already exists" in result.stderr:
                print(f"Topic '{topic}' already exists")
            else:
                print(f"Failed to create topic '{topic}': {result.stderr}")

        except subprocess.TimeoutExpired:
            print(f"Timeout creating topic '{topic}'")
        except Exception as e:
            print(f"Error creating topic '{topic}': {e}")

def list_topics():
    """List existing topics"""
    try:
        cmd = [
            "kafka-topics", "--bootstrap-server", "localhost:9092",
            "--list"
        ]

        result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)

        if result.returncode == 0:
            print("\nExisting topics:")
            for line in result.stdout.strip().split('\n'):
                if line.strip():
                    print(f"  {line.strip()}")
        else:
            print(f"Failed to list topics: {result.stderr}")

    except Exception as e:
        print(f"Error listing topics: {e}")

if __name__ == "__main__":
    print("Creating Kafka topics...")
    create_topics()
    print("\nTopic creation completed")
    list_topics()
