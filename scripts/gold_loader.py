#!/usr/bin/env python3
"""
Gold Layer Loader: Silver to PostgreSQL
Loads clean Silver data into PostgreSQL data warehouse with star schema
Runs daily via Airflow
"""

import sys
from datetime import datetime, timedelta
from typing import Dict, Any, Optional

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, max, min, sum, avg, row_number,
    to_date, year, month, dayofmonth, date_format,
    when, lit, current_timestamp, broadcast
)
from pyspark.sql.window import Window

import psycopg2
from psycopg2.extras import execute_values

class GoldLayerLoader:
    """Loads data from Silver layer to PostgreSQL Gold layer"""

    def __init__(self, processing_date: Optional[str] = None):
        self.spark = self._create_spark_session()
        self.processing_date = processing_date or (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')

        # PostgreSQL connection details
        self.postgres_config = {
            'host': 'postgres',
            'port': '5432',
            'database': 'payments_warehouse',
            'user': 'payments_user',
            'password': 'payments_password'
        }

        self.silver_path = "/opt/spark/silver/payments"

    def _create_spark_session(self) -> SparkSession:
        """Create Spark session for Gold layer processing"""
        return SparkSession.builder \
            .appName("GoldLayerLoader") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .getOrCreate()

    def get_postgres_connection(self):
        """Get PostgreSQL connection"""
        return psycopg2.connect(**self.postgres_config)

    def read_silver_data(self, date_filter: Optional[str] = None):
        """Read Silver layer data"""
        print(f"Reading Silver data for processing date: {date_filter or 'all'}")

        if date_filter:
            silver_df = self.spark.read.parquet(f"{self.silver_path}/processing_date={date_filter}")
        else:
            silver_df = self.spark.read.parquet(self.silver_path)

        print(f"Read {silver_df.count()} records from Silver layer")
        return silver_df

    def load_dimension_date(self, df):
        """Load date dimension data"""
        print("Loading date dimension...")

        # Extract unique dates from transactions
        date_df = df.select(
            to_date(col("ts_event")).alias("full_date")
        ).distinct().filter(col("full_date").isNotNull())

        # Add date dimension fields
        date_dimension_df = date_df \
            .withColumn("year", year(col("full_date"))) \
            .withColumn("month", month(col("full_date"))) \
            .withColumn("day", dayofmonth(col("full_date"))) \
            .withColumn("quarter", (month(col("full_date")) - 1) // 3 + 1) \
            .withColumn("day_of_week", date_format(col("full_date"), "u").cast("integer")) \
            .withColumn("month_name", date_format(col("full_date"), "MMMM")) \
            .withColumn("day_name", date_format(col("full_date"), "EEEE")) \
            .withColumn("is_weekend", date_format(col("full_date"), "u").cast("integer").isin([6, 7])) \
            .withColumn("fiscal_year", year(col("full_date"))) \
            .withColumn("fiscal_quarter", (month(col("full_date")) - 1) // 3 + 1)

        # Convert to list for bulk insert
        date_records = date_dimension_df.collect()

        if date_records:
            conn = self.get_postgres_connection()
            cursor = conn.cursor()

            # Use UPSERT (INSERT ... ON CONFLICT)
            insert_query = """
                INSERT INTO dim_date (
                    full_date, year, month, day, quarter, day_of_week,
                    month_name, day_name, is_weekend, fiscal_year, fiscal_quarter
                ) VALUES %s
                ON CONFLICT (full_date) DO NOTHING
            """

            # Convert records to tuple format
            records = [
                (
                    record["full_date"],
                    record["year"],
                    record["month"],
                    record["day"],
                    record["quarter"],
                    record["day_of_week"],
                    record["month_name"],
                    record["day_name"],
                    record["is_weekend"],
                    record["fiscal_year"],
                    record["fiscal_quarter"]
                ) for record in date_records
            ]

            execute_values(cursor, insert_query, records)
            conn.commit()

            inserted = cursor.rowcount
            print(f"Inserted/Updated {inserted} date dimension records")

            cursor.close()
            conn.close()

    def load_dimension_card(self, df):
        """Load card dimension data"""
        print("Loading card dimension...")

        # Extract unique card hashes
        card_df = df.select("card_hash").distinct().filter(col("card_hash").isNotNull())

        # For demo purposes, we'll infer some card properties from BIN
        # In reality, you'd use a proper BIN database
        card_dimension_df = card_df \
            .withColumn("card_bin", col("card_hash").substr(1, 8)) \
            .withColumn("card_brand",
                       when(col("card_bin").startswith("4"), "Visa")
                       .when(col("card_bin").startswith("5"), "Mastercard")
                       .when(col("card_bin").startswith("34") | col("card_bin").startswith("37"), "American Express")
                       .otherwise("Other")) \
            .withColumn("card_type", lit("Credit")) \
            .withColumn("issuing_country", lit("US"))

        card_records = card_dimension_df.collect()

        if card_records:
            conn = self.get_postgres_connection()
            cursor = conn.cursor()

            insert_query = """
                INSERT INTO dim_card (card_hash, card_bin, card_brand, card_type, issuing_country)
                VALUES %s
                ON CONFLICT (card_hash) DO NOTHING
            """

            records = [
                (
                    record["card_hash"],
                    record["card_bin"],
                    record["card_brand"],
                    record["card_type"],
                    record["issuing_country"]
                ) for record in card_records
            ]

            execute_values(cursor, insert_query, records)
            conn.commit()

            inserted = cursor.rowcount
            print(f"Inserted/Updated {inserted} card dimension records")

            cursor.close()
            conn.close()

    def load_dimension_merchant(self, df):
        """Load merchant dimension data"""
        print("Loading merchant dimension...")

        # Extract unique merchant IDs and enrich with merchant data
        merchant_df = df.select("merchant_id").distinct().filter(col("merchant_id").isNotNull())

        # For demo, we'll use static merchant data, but in reality this would come from a merchant master table
        merchant_data = {
            "M98765": {"name": "Amazon", "category": "Online Retail", "mcc": "5411"},
            "M87654": {"name": "Walmart", "category": "Retail", "mcc": "5411"},
            "M76543": {"name": "Uber", "category": "Transportation", "mcc": "4121"},
            "M65432": {"name": "Starbucks", "category": "Food & Beverage", "mcc": "5814"},
            "M54321": {"name": "Netflix", "category": "Entertainment", "mcc": "4899"},
            "M43210": {"name": "Shell", "category": "Gas Station", "mcc": "5541"},
            "M32109": {"name": "CVS Pharmacy", "category": "Healthcare", "mcc": "5912"},
            "M21098": {"name": "Target", "category": "Retail", "mcc": "5311"}
        }

        merchant_dimension_df = merchant_df \
            .withColumn("merchant_name",
                       when(col("merchant_id") == "M98765", "Amazon")
                       .when(col("merchant_id") == "M87654", "Walmart")
                       .when(col("merchant_id") == "M76543", "Uber")
                       .when(col("merchant_id") == "M65432", "Starbucks")
                       .when(col("merchant_id") == "M54321", "Netflix")
                       .when(col("merchant_id") == "M43210", "Shell")
                       .when(col("merchant_id") == "M32109", "CVS Pharmacy")
                       .when(col("merchant_id") == "M21098", "Target")
                       .otherwise("Unknown Merchant")) \
            .withColumn("merchant_category",
                       when(col("merchant_id").isin(list(merchant_data.keys())),
                            lit(merchant_data.get(col("merchant_id"), {}).get("category", "Unknown")))
                       .otherwise("Unknown")) \
            .withColumn("mcc", col("merchant_id")) \
            .withColumn("mcc_description", lit("Merchant Category")) \
            .withColumn("risk_category",
                       when(col("merchant_id").isin(["M99999", "M88888"]), "HIGH")
                       .otherwise("LOW")) \
            .withColumn("is_blacklisted",
                       col("merchant_id").isin(["M99999", "M88888"]))

        merchant_records = merchant_dimension_df.collect()

        if merchant_records:
            conn = self.get_postgres_connection()
            cursor = conn.cursor()

            insert_query = """
                INSERT INTO dim_merchant (
                    merchant_id, merchant_name, merchant_category, mcc,
                    mcc_description, risk_category, is_blacklisted
                ) VALUES %s
                ON CONFLICT (merchant_id) DO UPDATE SET
                    merchant_name = EXCLUDED.merchant_name,
                    merchant_category = EXCLUDED.merchant_category,
                    mcc = EXCLUDED.mcc,
                    risk_category = EXCLUDED.risk_category,
                    is_blacklisted = EXCLUDED.is_blacklisted,
                    updated_at = CURRENT_TIMESTAMP
            """

            records = [
                (
                    record["merchant_id"],
                    record["merchant_name"],
                    record["merchant_category"],
                    record["mcc"],
                    record["mcc_description"],
                    record["risk_category"],
                    record["is_blacklisted"]
                ) for record in merchant_records
            ]

            execute_values(cursor, insert_query, records)
            conn.commit()

            inserted = cursor.rowcount
            print(f"Inserted/Updated {inserted} merchant dimension records")

            cursor.close()
            conn.close()

    def load_dimension_location(self, df):
        """Load location dimension data"""
        print("Loading location dimension...")

        location_df = df.select("location").distinct().filter(col("location").isNotNull())

        # Simple location parsing (in reality, you'd use a geocoding service)
        location_dimension_df = location_df \
            .withColumn("city",
                       when(col("location").contains(","), split(col("location"), ", ")[0])
                       .otherwise(col("location"))) \
            .withColumn("country",
                       when(col("location").contains(","), split(col("location"), ", ")[1])
                       .otherwise("Unknown")) \
            .withColumn("country_code",
                       when(col("country") == "USA", "US")
                       .when(col("country") == "UK", "GB")
                       .when(col("country") == "Canada", "CA")
                       .otherwise("XX")) \
            .withColumn("risk_level",
                       when(col("country").isin(["Nigeria", "Iran", "North Korea"]), "HIGH")
                       .otherwise("LOW"))

        location_records = location_dimension_df.collect()

        if location_records:
            conn = self.get_postgres_connection()
            cursor = conn.cursor()

            insert_query = """
                INSERT INTO dim_location (location_string, city, country, country_code, risk_level)
                VALUES %s
                ON CONFLICT (location_string) DO NOTHING
            """

            records = [
                (
                    record["location"],
                    record["city"],
                    record["country"],
                    record["country_code"],
                    record["risk_level"]
                ) for record in location_records
            ]

            execute_values(cursor, insert_query, records)
            conn.commit()

            inserted = cursor.rowcount
            print(f"Inserted/Updated {inserted} location dimension records")

            cursor.close()
            conn.close()

    def load_fact_transactions(self, df):
        """Load transaction facts"""
        print("Loading transaction facts...")

        # Get dimension keys by joining with existing dimensions
        fact_df = df.alias("t") \
            .join(
                self.spark.table("dim_date").alias("dd"),
                to_date(col("t.ts_event")) == col("dd.full_date"),
                "left"
            ) \
            .join(
                self.spark.table("dim_card").alias("dc"),
                col("t.card_hash") == col("dc.card_hash"),
                "left"
            ) \
            .join(
                self.spark.table("dim_merchant").alias("dm"),
                col("t.merchant_id") == col("dm.merchant_id"),
                "left"
            ) \
            .join(
                self.spark.table("dim_location").alias("dl"),
                col("t.location") == col("dl.location_string"),
                "left"
            ) \
            .join(
                self.spark.table("dim_currency").alias("dcurr"),
                col("t.currency") == col("dcurr.currency_code"),
                "left"
            ) \
            .select(
                col("t.transaction_id"),
                col("dd.date_key"),
                col("dc.card_key"),
                col("dm.merchant_key"),
                col("dl.location_key"),
                col("dcurr.currency_key"),
                col("t.amount").alias("amount_original"),
                col("t.amount").alias("amount_usd"),  # For now, assuming amounts are in USD
                col("t.channel"),
                col("t.auth_result"),
                col("t.processing_timestamp"),
                col("t.risk_score"),
                col("t.is_fraudulent"),
                col("t.fraud_flags"),
                col("t.batch_id")
            )

        fact_records = fact_df.collect()

        if fact_records:
            conn = self.get_postgres_connection()
            cursor = conn.cursor()

            insert_query = """
                INSERT INTO fact_transactions (
                    transaction_id, date_key, card_key, merchant_key, location_key,
                    currency_key, amount_original, amount_usd, channel, auth_result,
                    processing_timestamp, risk_score, is_fraudulent, fraud_flags, batch_id
                ) VALUES %s
                ON CONFLICT (transaction_id) DO UPDATE SET
                    date_key = EXCLUDED.date_key,
                    card_key = EXCLUDED.card_key,
                    merchant_key = EXCLUDED.merchant_key,
                    location_key = EXCLUDED.location_key,
                    currency_key = EXCLUDED.currency_key,
                    amount_original = EXCLUDED.amount_original,
                    amount_usd = EXCLUDED.amount_usd,
                    channel = EXCLUDED.channel,
                    auth_result = EXCLUDED.auth_result,
                    processing_timestamp = EXCLUDED.processing_timestamp,
                    risk_score = EXCLUDED.risk_score,
                    is_fraudulent = EXCLUDED.is_fraudulent,
                    fraud_flags = EXCLUDED.fraud_flags,
                    batch_id = EXCLUDED.batch_id,
                    created_at = CURRENT_TIMESTAMP
            """

            records = [
                (
                    record["transaction_id"],
                    record["date_key"],
                    record["card_key"],
                    record["merchant_key"],
                    record["location_key"],
                    record["currency_key"],
                    record["amount_original"],
                    record["amount_usd"],
                    record["channel"],
                    record["auth_result"],
                    record["processing_timestamp"],
                    record["risk_score"],
                    record["is_fraudulent"],
                    record["fraud_flags"],
                    record["batch_id"]
                ) for record in fact_records
            ]

            execute_values(cursor, insert_query, records)
            conn.commit()

            inserted = cursor.rowcount
            print(f"Inserted/Updated {inserted} transaction fact records")

            cursor.close()
            conn.close()

    def load_gold_layer(self):
        """Main function to load all data to Gold layer"""
        print(f"Starting Gold layer load for processing date: {self.processing_date}")

        # Read Silver data
        silver_df = self.read_silver_data(self.processing_date)

        if silver_df.count() == 0:
            print("No Silver data to load")
            return

        # Load dimensions first (they need to exist before facts)
        self.load_dimension_date(silver_df)
        self.load_dimension_card(silver_df)
        self.load_dimension_merchant(silver_df)
        self.load_dimension_location(silver_df)

        # Load facts
        self.load_fact_transactions(silver_df)

        print("Gold layer load completed successfully")

def main():
    """Main function"""
    if len(sys.argv) > 1:
        processing_date = sys.argv[1]
    else:
        # Default to yesterday's date
        processing_date = (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')

    loader = GoldLayerLoader(processing_date)
    loader.load_gold_layer()

if __name__ == "__main__":
    main()
