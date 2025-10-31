#!/usr/bin/env python3
"""
Gold Layer Loader - Loads data from Silver to Gold layer in PostgreSQL
Calculates daily settlements and generates reports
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

def load_settlement_data(processing_date):
    """Load settlement data for the given date"""
    logger.info(f"Loading settlement data for date: {processing_date}")

    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                # Check if there's any data first
                cursor.execute("SELECT COUNT(*) FROM fact_transactions_enriched WHERE transaction_date = %s", (processing_date,))
                data_count = cursor.fetchone()[0]

                if data_count == 0:
                    logger.info(f"No transaction data found for date: {processing_date}")
                    return 0

                # Insert settlement data into fact_settlement_daily
                settlement_query = """
                INSERT INTO fact_settlement_daily (
                    date_key, merchant_key, currency_key, total_transactions,
                    total_amount, total_amount_usd, total_fees, net_settlement_amount,
                    approved_transactions, declined_transactions, fraudulent_transactions,
                    avg_transaction_amount, success_rate_percent, settlement_date,
                    batch_id, created_at
                )
                SELECT
                    dd.date_key,
                    dm.merchant_key,
                    dc.currency_key,
                    COUNT(*) as total_transactions,
                    COALESCE(SUM(ft.amount_original), 0) as total_amount,
                    COALESCE(SUM(ft.amount_usd), 0) as total_amount_usd,
                    -- Fee calculations (2.5% + $0.30 per transaction)
                    ROUND(
                        (COALESCE(SUM(ft.amount_usd), 0) * 0.025) + (COUNT(*) * 0.30), 2
                    ) as total_fees,
                    ROUND(
                        COALESCE(SUM(ft.amount_usd), 0) - ((COALESCE(SUM(ft.amount_usd), 0) * 0.025) + (COUNT(*) * 0.30)), 2
                    ) as net_settlement_amount,
                    -- Transaction breakdown
                    SUM(CASE WHEN ft.auth_result = 'APPROVED' THEN 1 ELSE 0 END) as approved_transactions,
                    SUM(CASE WHEN ft.auth_result = 'DECLINED' THEN 1 ELSE 0 END) as declined_transactions,
                    SUM(CASE WHEN ft.is_fraudulent THEN 1 ELSE 0 END) as fraudulent_transactions,
                    -- Performance metrics
                    AVG(ft.amount_usd) as avg_transaction_amount,
                    ROUND(
                        (SUM(CASE WHEN ft.auth_result = 'APPROVED' THEN 1 ELSE 0 END) / COUNT(*)::FLOAT) * 100, 2
                    ) as success_rate_percent,
                    -- Metadata
                    dd.full_date as settlement_date,
                    'batch_' || TO_CHAR(CURRENT_TIMESTAMP, 'YYYYMMDD_HH24MISS') as batch_id,
                    CURRENT_TIMESTAMP as created_at
                FROM fact_transactions_enriched ft
                JOIN dim_date dd ON ft.transaction_date = dd.full_date
                JOIN dim_merchant dm ON COALESCE(ft.merchant_id, '') = dm.merchant_id
                JOIN dim_currency dc ON COALESCE(ft.currency, 'USD') = dc.currency_code
                WHERE dd.full_date = %s
                GROUP BY dd.date_key, dm.merchant_key, dc.currency_key, dd.full_date
                ON CONFLICT (date_key, merchant_key, currency_key) DO UPDATE SET
                    total_transactions = EXCLUDED.total_transactions,
                    total_amount = EXCLUDED.total_amount,
                    total_amount_usd = EXCLUDED.total_amount_usd,
                    total_fees = EXCLUDED.total_fees,
                    net_settlement_amount = EXCLUDED.net_settlement_amount,
                    approved_transactions = EXCLUDED.approved_transactions,
                    declined_transactions = EXCLUDED.declined_transactions,
                    fraudulent_transactions = EXCLUDED.fraudulent_transactions,
                    avg_transaction_amount = EXCLUDED.avg_transaction_amount,
                    success_rate_percent = EXCLUDED.success_rate_percent,
                    batch_id = EXCLUDED.batch_id,
                    created_at = EXCLUDED.created_at;
                """

                cursor.execute(settlement_query, (processing_date,))
                rows_affected = cursor.rowcount
                logger.info(f"Settlement data loaded. Rows affected: {rows_affected}")

                conn.commit()
                return rows_affected

    except Exception as e:
        logger.error(f"Error loading settlement data: {e}")
        raise

def generate_settlement_report(processing_date):
    """Generate settlement report CSV"""
    logger.info(f"Generating settlement report for date: {processing_date}")

    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                # Create reports directory if it doesn't exist
                os.makedirs('/reports', exist_ok=True)

                # Generate settlement report
                report_query = """
                COPY (
                    SELECT
                        'merchant_id,merchant_name,currency_code,total_transactions,gross_amount,total_fees,net_settlement_amount,success_rate_percent,settlement_date' as header
                    UNION ALL
                    SELECT
                        dm.merchant_id || ',' ||
                        dm.merchant_name || ',' ||
                        dc.currency_code || ',' ||
                        fsd.total_transactions || ',' ||
                        fsd.total_amount_usd || ',' ||
                        fsd.total_fees || ',' ||
                        fsd.net_settlement_amount || ',' ||
                        fsd.success_rate_percent || ',' ||
                        fsd.settlement_date
                    FROM fact_settlement_daily fsd
                    JOIN dim_merchant dm ON fsd.merchant_key = dm.merchant_key
                    JOIN dim_currency dc ON fsd.currency_key = dc.currency_key
                    WHERE fsd.settlement_date = %s
                    ORDER BY fsd.total_amount_usd DESC
                ) TO %s WITH CSV;
                """

                report_file = f'/reports/settlement_report_{processing_date.replace("-", "_")}.csv'
                cursor.execute(report_query, (processing_date, report_file))
                logger.info(f"Settlement report generated: {report_file}")

    except Exception as e:
        logger.error(f"Error generating settlement report: {e}")
        raise

def main():
    """Main function"""
    if len(sys.argv) != 2:
        logger.error("Usage: python gold_loader.py <processing_date>")
        sys.exit(1)

    processing_date = sys.argv[1]
    logger.info(f"Starting Gold Layer processing for date: {processing_date}")

    try:
        # Load settlement data
        rows_affected = load_settlement_data(processing_date)

        if rows_affected > 0:
            # Generate settlement report
            generate_settlement_report(processing_date)
            logger.info("Gold Layer processing completed successfully")
        else:
            logger.warning("No data found for settlement processing")

    except Exception as e:
        logger.error(f"Gold Layer processing failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
