#!/usr/bin/env python3
"""
Helper utility to bootstrap the streaming stack from the host machine.

The script simply validates that the docker-compose services are running
and prints instructions for interacting with the pipeline. It no longer
attempts to exec into containers on the user's behalf (that behaviour
previously failed on non-Unix terminals).
"""

from __future__ import annotations

import subprocess
import sys
from datetime import datetime
from typing import List

REQUIRED_SERVICES: List[str] = ["payments-kafka", "payments-spark-master", "payments-postgres"]


def docker_compose_ps() -> str:
    """Return the output of `docker compose ps` if available."""
    try:
        result = subprocess.run(
            ["docker", "compose", "ps"],
            check=False,
            capture_output=True,
            text=True,
        )
        if result.returncode == 0:
            return result.stdout
    except FileNotFoundError:
        pass
    return ""


def docker_ps() -> str:
    """Return the output of `docker ps` as a fallback."""
    result = subprocess.run(
        ["docker", "ps"],
        check=False,
        capture_output=True,
        text=True,
    )
    return result.stdout


def main() -> None:
    print("=" * 72)
    print("Payments Data Platform - Quick Start Helper")
    print("=" * 72)
    print(f"Generated at: {datetime.utcnow():%Y-%m-%d %H:%M:%S} UTC\n")

    compose_output = docker_compose_ps()
    docker_output = docker_ps()

    print("Docker services (docker compose ps):")
    print(compose_output or "[no output - docker compose not available]")
    print("\nDocker services (docker ps):")
    print(docker_output or "[no running containers detected]")

    missing = [svc for svc in REQUIRED_SERVICES if svc not in docker_output]
    if missing:
        print("\n[WARN] The following containers are not running:")
        for svc in missing:
            print(f"   - {svc}")
        print("\nStart the stack first:")
        print("   docker compose up -d")
        sys.exit(1)

    print("\n[OK] Core containers detected. Next steps:")
    print("1. Stream data into Kafka:")
    print("      docker exec payments-kafka-producer python /app/kafka_producer.py 50 0.2")
    print("2. Start the Bronze streaming job (inside Spark master):")
    print("      docker exec -it payments-spark-master \\")
    print("         python /opt/spark/work/streaming/bronze_processor.py")
    print("3. Trigger the Silver batch job manually (optional):")
    print("      docker exec payments-spark-master \\")
    print("         python /opt/spark/work/batch/silver_processor.py --date $(date -I)")
    print("4. Kick off the Gold loader and dbt pipeline via Airflow UI (http://localhost:8081).")
    print("\nTip: use `python demonstrate_system.py` for a scripted end-to-end demo.\n")


if __name__ == "__main__":
    main()
