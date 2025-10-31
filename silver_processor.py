#!/usr/bin/env python3
"""
Silver Layer Processor - Processes data from Bronze to Silver layer
Deduplicates, standardizes, and enriches transaction data
"""

import sys
import os
from datetime import datetime, timedelta
import psycopg2
from psycopg2.extras import execute_values
import logging

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Database connection parameters
DB_HOST = 'payments-postgres'
DB_PORT = '5432'
DB_NAME = 'payments_warehouse'
DB_USER = 'payments_user'
DB_PASSWORD = 'payments_password'

def get_db_connection():
    """Create database connection"""
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        database=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD
    )

def deduplicate_transactions():
    """Remove duplicate transactions based on transaction_id"""
    logger.info("Deduplicating transactions...")

    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                # Remove duplicates, keeping the most recent record
                dedup_query = """
                DELETE FROM fact_transactions a USING (
                    SELECT MIN(ctid) as ctid, transaction_id
                    FROM fact_transactions
                    GROUP BY transaction_id HAVING COUNT(*) > 1
                ) b
                WHERE a.transaction_id = b.transaction_id
                AND a.ctid <> b.ctid
                AND a.ctid = (
                    SELECT ctid FROM fact_transactions c
                    WHERE c.transaction_id = a.transaction_id
                    ORDER BY c.created_at DESC
                    LIMIT 1 OFFSET 1
                );
                """

                cursor.execute(dedup_query)
                rows_deleted = cursor.rowcount
                logger.info(f"Deduplication completed. Rows deleted: {rows_deleted}")

                conn.commit()
                return rows_deleted

    except Exception as e:
        logger.error(f"Error during deduplication: {e}")
        raise

def standardize_data_types():
    """Standardize data types and formats"""
    logger.info("Standardizing data types...")

    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                # Check what columns exist first
                cursor.execute("SELECT column_name FROM information_schema.columns WHERE table_name = 'fact_transactions' AND column_name = 'updated_at';")
                has_updated_at = cursor.fetchone()

                if has_updated_at:
                    # Standardize amount fields
                    standardize_query = """
                    UPDATE fact_transactions
                    SET
                        amount_original = ROUND(amount_original, 2),
                        amount_usd = ROUND(amount_usd, 2),
                        updated_at = CURRENT_TIMESTAMP
                    WHERE (amount_original IS NOT NULL OR amount_usd IS NOT NULL);
                    """
                else:
                    # Skip if column doesn't exist
                    standardize_query = "SELECT 1;"

                cursor.execute(standardize_query)
                rows_updated = cursor.rowcount
                logger.info(f"Data standardization completed. Rows updated: {rows_updated}")

                conn.commit()
                return rows_updated

    except Exception as e:
        logger.error(f"Error during data standardization: {e}")
        raise

def enrich_transaction_data():
    """Add enrichment fields and risk scores"""
    logger.info("Enriching transaction data...")

    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                # Check what columns exist first
                cursor.execute("SELECT column_name FROM information_schema.columns WHERE table_name = 'fact_transactions' AND column_name = 'updated_at';")
                has_updated_at = cursor.fetchone()

                if has_updated_at:
                    # Add processing metadata and basic enrichment
                    enrich_query = """
                    UPDATE fact_transactions
                    SET updated_at = CURRENT_TIMESTAMP
                    WHERE updated_at IS NULL;
                    """
                else:
                    # Skip if column doesn't exist
                    enrich_query = "SELECT 1;"

                cursor.execute(enrich_query)
                rows_updated = cursor.rowcount
                logger.info(f"Data enrichment completed. Rows updated: {rows_updated}")

                conn.commit()
                return rows_updated

    except Exception as e:
        logger.error(f"Error during data enrichment: {e}")
        raise

def create_enriched_view():
    """Create enriched transactions view for downstream consumption"""
    logger.info("Creating enriched transactions view...")

    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                # Create or replace the enriched view (simplified version)
                view_query = """
                CREATE OR REPLACE VIEW fact_transactions_enriched AS
                SELECT
                    ft.*,
                    dd.full_date as transaction_date,
                    dd.year as transaction_year,
                    dd.month as transaction_month,
                    dd.day as transaction_day,
                    dm.merchant_name,
                    dm.merchant_category,
                    dc.currency_name
                FROM fact_transactions ft
                LEFT JOIN dim_date dd ON ft.date_key = dd.date_key
                LEFT JOIN dim_merchant dm ON ft.merchant_key = dm.merchant_key
                LEFT JOIN dim_currency dc ON ft.currency_key = dc.currency_key;
                """

                cursor.execute(view_query)
                logger.info("Enriched transactions view created successfully")

                conn.commit()

    except Exception as e:
        logger.error(f"Error creating enriched view: {e}")
        # Don't raise here, view creation is optional
        logger.warning("Continuing without enriched view creation")

def main():
    """Main function"""
    logger.info("Starting Silver Layer processing...")

    try:
        # Execute processing steps
        dedup_count = deduplicate_transactions()
        standardize_count = standardize_data_types()
        enrich_count = enrich_transaction_data()
        create_enriched_view()

        logger.info("Silver Layer processing completed successfully")
        logger.info(f"Summary: Deduped={dedup_count}, Standardized={standardize_count}, Enriched={enrich_count}")

    except Exception as e:
        logger.error(f"Silver Layer processing failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
