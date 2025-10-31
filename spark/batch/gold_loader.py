#!/usr/bin/env python3
"""
Loads curated Silver data into PostgreSQL staging tables (Gold ingress).

The loader reads the Silver parquet dataset for a given processing date,
then upserts the rows into the `stg_payments` table. Downstream dbt models
materialise the dimensional model from this staging layer.
"""

import argparse
import os
from datetime import datetime, timedelta
from typing import Dict, Iterable, Optional, Tuple

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession

SILVER_PATH = os.getenv("SILVER_PATH", "/opt/spark/work/silver/payments/transactions")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("POSTGRES_DB", "payments_warehouse")
PG_USER = os.getenv("POSTGRES_USER", "payments_user")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "payments_password")

STAGING_TABLE = "stg_payments"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Silver -> Postgres loader")
    parser.add_argument(
        "--date",
        dest="process_date",
        help="Processing date (YYYY-MM-DD). Defaults to yesterday.",
    )
    return parser.parse_args()


class GoldLoader:
    """Handles Silver ingestion into PostgreSQL staging tables."""

    def __init__(self, spark: SparkSession, process_date: Optional[str]) -> None:
        self.spark = spark
        self.process_date = process_date or (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d")

    def run(self) -> Dict[str, int]:
        silver_df = self._read_silver()
        if silver_df is None or silver_df.rdd.isEmpty():
            print(f"No Silver data found for {self.process_date}")
            return {"records_loaded": 0}

        records = self._prepare_records(silver_df)
        if not records:
            print("Silver dataset produced no rows after filtering.")
            return {"records_loaded": 0}

        loaded = self._upsert_records(records)
        print(f"Loaded {loaded} rows into {STAGING_TABLE} for {self.process_date}")
        return {"records_loaded": loaded}

    def _read_silver(self) -> Optional[DataFrame]:
        """Read the Silver dataset for the requested processing date."""
        input_path = os.path.join(SILVER_PATH, f"processing_date={self.process_date}")
        try:
            print(f"Reading Silver data from {input_path}")
            return self.spark.read.option("basePath", SILVER_PATH).parquet(input_path)
        except Exception as exc:  # pylint: disable=broad-except
            print(f"Unable to read Silver data: {exc}")
            return None

    def _prepare_records(self, df: DataFrame) -> Iterable[Tuple]:
        """Project rows into tuples matching the staging table schema."""
        projected = (
            df.select(
                "transaction_id",
                "event_ts",
                "transaction_date",
                "processing_date",
                "processed_at",
                "card_hash",
                "merchant_id",
                "amount",
                "currency",
                "mcc",
                "channel",
                "auth_result",
                "location",
                "merchant_country",
                "merchant_city",
                "risk_score",
                "risk_level",
                "is_fraudulent",
                "fraud_flags_str",
                "velocity_count",
                "decline_rate",
                "batch_id",
            )
            .collect()
        )

        return [
            (
                row.transaction_id,
                row.event_ts,
                row.transaction_date,
                row.processing_date,
                row.processed_at,
                row.card_hash,
                row.merchant_id,
                float(row.amount) if row.amount is not None else None,
                row.currency,
                row.mcc,
                row.channel,
                row.auth_result,
                row.location,
                row.merchant_country,
                row.merchant_city,
                int(row.risk_score) if row.risk_score is not None else None,
                row.risk_level,
                bool(row.is_fraudulent) if row.is_fraudulent is not None else False,
                row.fraud_flags_str,
                int(row.velocity_count) if row.velocity_count is not None else None,
                float(row.decline_rate) if row.decline_rate is not None else None,
                row.batch_id,
            )
            for row in projected
        ]

    def _upsert_records(self, records: Iterable[Tuple]) -> int:
        """Bulk upsert records into PostgreSQL staging table."""
        conn = psycopg2.connect(
            host=PG_HOST,
            port=PG_PORT,
            dbname=PG_DB,
            user=PG_USER,
            password=PG_PASSWORD,
        )

        try:
            with conn, conn.cursor() as cur:
                execute_values(
                    cur,
                    f"""
                    INSERT INTO {STAGING_TABLE} (
                        transaction_id,
                        event_ts,
                        transaction_date,
                        processing_date,
                        processed_at,
                        card_hash,
                        merchant_id,
                        amount,
                        currency,
                        mcc,
                        channel,
                        auth_result,
                        location,
                        merchant_country,
                        merchant_city,
                        risk_score,
                        risk_level,
                        is_fraudulent,
                        fraud_flags,
                        velocity_count,
                        decline_rate,
                        bronze_batch_id
                    )
                    VALUES %s
                    ON CONFLICT (transaction_id) DO UPDATE SET
                        event_ts = EXCLUDED.event_ts,
                        transaction_date = EXCLUDED.transaction_date,
                        processing_date = EXCLUDED.processing_date,
                        processed_at = EXCLUDED.processed_at,
                        card_hash = EXCLUDED.card_hash,
                        merchant_id = EXCLUDED.merchant_id,
                        amount = EXCLUDED.amount,
                        currency = EXCLUDED.currency,
                        mcc = EXCLUDED.mcc,
                        channel = EXCLUDED.channel,
                        auth_result = EXCLUDED.auth_result,
                        location = EXCLUDED.location,
                        merchant_country = EXCLUDED.merchant_country,
                        merchant_city = EXCLUDED.merchant_city,
                        risk_score = EXCLUDED.risk_score,
                        risk_level = EXCLUDED.risk_level,
                        is_fraudulent = EXCLUDED.is_fraudulent,
                        fraud_flags = EXCLUDED.fraud_flags,
                        velocity_count = EXCLUDED.velocity_count,
                        decline_rate = EXCLUDED.decline_rate,
                        bronze_batch_id = EXCLUDED.bronze_batch_id,
                        updated_at = CURRENT_TIMESTAMP
                    """,
                    list(records),
                )
                return cur.rowcount
        finally:
            conn.close()


def main() -> None:
    args = parse_args()
    spark = (
        SparkSession.builder.appName("payments-gold-loader")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    loader = GoldLoader(spark, args.process_date)
    loader.run()

    spark.stop()


if __name__ == "__main__":
    main()
