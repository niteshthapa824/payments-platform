#!/usr/bin/env python3
"""
Daily Report Generation Script
Generates settlement and fraud alert reports from the data warehouse
"""

import sys
import csv
from datetime import datetime, timedelta
from typing import Dict, List, Any

import psycopg2
from psycopg2.extras import RealDictCursor

class ReportGenerator:
    """Generates daily reports from the payments data warehouse"""

    def __init__(self):
        self.postgres_config = {
            'host': 'postgres',
            'port': '5432',
            'database': 'payments_warehouse',
            'user': 'payments_user',
            'password': 'payments_password'
        }

    def get_postgres_connection(self):
        """Get PostgreSQL connection"""
        return psycopg2.connect(**self.postgres_config)

    def generate_settlement_report(self, report_date: str) -> str:
        """Generate daily settlement report"""
        print(f"Generating settlement report for {report_date}...")

        conn = self.get_postgres_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)

        # Query for settlement data based on Silver staging table
        settlement_query = """
        WITH merchant_summary AS (
            SELECT
                sp.merchant_id,
                COALESCE(dm.merchant_name, sp.merchant_id) AS merchant_name,
                COALESCE(dm.merchant_category, 'UNKNOWN') AS merchant_category,
                UPPER(sp.currency) AS currency_code,
                COUNT(*) AS total_transactions,
                SUM(sp.amount)::numeric(18,2) AS gross_amount,
                AVG(sp.amount)::numeric(18,2) AS avg_amount,
                SUM(CASE WHEN sp.is_fraudulent THEN sp.amount ELSE 0 END)::numeric(18,2) AS fraud_volume,
                SUM(CASE WHEN sp.is_fraudulent THEN 1 ELSE 0 END) AS fraud_count
            FROM stg_payments sp
            LEFT JOIN dim_merchant dm ON dm.merchant_id = sp.merchant_id
            WHERE sp.transaction_date = %s::date
            GROUP BY sp.merchant_id, dm.merchant_name, dm.merchant_category, UPPER(sp.currency)
        )
        SELECT
            merchant_id,
            merchant_name,
            merchant_category,
            currency_code,
            total_transactions,
            gross_amount AS total_volume_usd,
            avg_amount AS avg_transaction_amount,
            fraud_volume AS fraud_volume_usd,
            ROUND(
                CASE
                    WHEN total_transactions = 0 THEN 0
                    ELSE fraud_count::numeric * 100.0 / total_transactions
                END,
                2
            ) AS fraud_rate_percent,
            ROUND(
                (gross_amount * 0.025) + (total_transactions * 0.30),
                2
            ) AS processing_fees_usd,
            ROUND(
                gross_amount -
                ((gross_amount * 0.025) + (total_transactions * 0.30)) -
                fraud_volume,
                2
            ) AS net_settlement_usd
        FROM merchant_summary
        ORDER BY gross_amount DESC
        """

        cursor.execute(settlement_query, (report_date,))

        settlement_data = cursor.fetchall()

        # Generate CSV report
        report_filename = f"/tmp/settlement_report_{report_date}.csv"

        with open(report_filename, 'w', newline='') as csvfile:
            if settlement_data:
                fieldnames = settlement_data[0].keys()
                writer = csv.DictWriter(csvfile, fieldnames=fieldnames)

                writer.writeheader()
                for row in settlement_data:
                    # Convert any non-serializable types
                    clean_row = {}
                    for key, value in row.items():
                        if hasattr(value, 'isoformat'):  # datetime objects
                            clean_row[key] = value.isoformat()
                        else:
                            clean_row[key] = value
                    writer.writerow(clean_row)

        cursor.close()
        conn.close()

        print(f"Settlement report generated: {report_filename}")
        return report_filename

    def generate_fraud_report(self, report_date: str) -> str:
        """Generate fraud alerts report"""
        print(f"Generating fraud report for {report_date}...")

        conn = self.get_postgres_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)

        # Query for high-risk transactions
        fraud_query = """
        SELECT
            sp.transaction_id,
            sp.transaction_date,
            sp.amount,
            UPPER(sp.currency) AS currency_code,
            sp.merchant_id,
            COALESCE(dm.merchant_name, sp.merchant_id) AS merchant_name,
            COALESCE(dm.merchant_category, 'UNKNOWN') AS merchant_category,
            sp.location,
            sp.channel,
            sp.auth_result,
            sp.risk_score,
            sp.risk_level,
            sp.is_fraudulent,
            sp.fraud_flags,
            sp.merchant_country,
            sp.merchant_city,
            sp.velocity_count,
            sp.decline_rate,
            sp.event_ts,
            sp.processed_at
        FROM stg_payments sp
        LEFT JOIN dim_merchant dm ON dm.merchant_id = sp.merchant_id
        WHERE sp.transaction_date = %s::date
          AND sp.is_fraudulent = TRUE
        ORDER BY sp.risk_score DESC NULLS LAST, sp.amount DESC
        """

        cursor.execute(fraud_query, (report_date,))

        fraud_data = cursor.fetchall()

        # Generate CSV report
        report_filename = f"/tmp/fraud_report_{report_date}.csv"
        default_fields = [
            "transaction_id",
            "transaction_date",
            "amount",
            "currency_code",
            "card_hash",
            "merchant_id",
            "merchant_name",
            "merchant_category",
            "location",
            "channel",
            "auth_result",
            "risk_score",
            "risk_level",
            "is_fraudulent",
            "fraud_flags",
            "merchant_country",
            "merchant_city",
            "velocity_count",
            "decline_rate",
            "event_ts",
            "processed_at",
        ]

        with open(report_filename, 'w', newline='') as csvfile:
            fieldnames = list(fraud_data[0].keys()) if fraud_data else default_fields
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
            writer.writeheader()

            for row in fraud_data:
                # Convert any non-serializable types
                clean_row = {}
                for key, value in row.items():
                    if hasattr(value, 'isoformat'):  # datetime objects
                        clean_row[key] = value.isoformat()
                    elif isinstance(value, list):  # fraud_flags array
                        clean_row[key] = ', '.join(str(v) for v in value) if value else 'None'
                    else:
                        clean_row[key] = value
                writer.writerow(clean_row)

        # Generate summary statistics
        summary_stats = self._generate_fraud_summary(fraud_data, report_date)

        cursor.close()
        conn.close()

        print(f"Fraud report generated: {report_filename}")
        print(f"Fraud Summary: {summary_stats}")

        return report_filename

    def _generate_fraud_summary(self, fraud_data: List[Dict], report_date: str) -> Dict[str, Any]:
        """Generate summary statistics for fraud report"""
        if not fraud_data:
            return {"total_alerts": 0, "total_risk_amount": 0}

        total_amount = sum(float(row['amount']) for row in fraud_data if row['amount'] is not None)
        high_risk_count = sum(1 for row in fraud_data if row['risk_score'] >= 80)
        confirmed_fraud_count = sum(1 for row in fraud_data if row['is_fraudulent'])

        return {
            "total_alerts": len(fraud_data),
            "total_risk_amount_usd": round(total_amount, 2),
            "high_risk_transactions": high_risk_count,
            "confirmed_fraud_transactions": confirmed_fraud_count,
            "avg_risk_score": round(sum(float(row['risk_score']) for row in fraud_data if row['risk_score']) / len(fraud_data), 2)
        }

    def generate_daily_summary_report(self, report_date: str) -> str:
        """Generate a comprehensive daily summary report"""
        print(f"Generating daily summary report for {report_date}...")

        conn = self.get_postgres_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)

        # Comprehensive daily summary query
        summary_query = """
        SELECT
            sp.transaction_date AS full_date,
            TO_CHAR(sp.transaction_date, 'FMDay') AS day_name,
            CASE WHEN EXTRACT(ISODOW FROM sp.transaction_date) IN (6,7) THEN TRUE ELSE FALSE END AS is_weekend_day,

            -- Transaction metrics
            COUNT(*) AS total_transactions,
            SUM(sp.amount)::numeric(18,2) AS total_volume_usd,
            AVG(sp.amount)::numeric(18,2) AS avg_transaction_amount,

            -- Success metrics
            SUM(CASE WHEN UPPER(sp.auth_result) = 'APPROVED' THEN 1 ELSE 0 END) AS approved_transactions,
            SUM(CASE WHEN UPPER(sp.auth_result) = 'DECLINED' THEN 1 ELSE 0 END) AS declined_transactions,

            -- Fraud metrics
            SUM(CASE WHEN sp.is_fraudulent THEN 1 ELSE 0 END) AS fraudulent_transactions,
            SUM(CASE WHEN sp.is_fraudulent THEN sp.amount ELSE 0 END)::numeric(18,2) AS fraudulent_volume_usd,

            -- Channel breakdown
            SUM(CASE WHEN UPPER(sp.channel) = 'POS' THEN 1 ELSE 0 END) AS pos_transactions,
            SUM(CASE WHEN UPPER(sp.channel) = 'ONLINE' THEN 1 ELSE 0 END) AS online_transactions,
            SUM(CASE WHEN UPPER(sp.channel) = 'MOBILE' THEN 1 ELSE 0 END) AS mobile_transactions,
            SUM(CASE WHEN UPPER(sp.channel) = 'ATM' THEN 1 ELSE 0 END) AS atm_transactions,

            -- Merchant participation
            COUNT(DISTINCT sp.merchant_id) AS unique_merchants,

            -- Risk distribution
            AVG(sp.risk_score)::numeric(10,2) AS avg_risk_score,
            MAX(sp.risk_score) AS max_risk_score

        FROM stg_payments sp
        WHERE sp.transaction_date = %s::date
        GROUP BY sp.transaction_date
        """

        cursor.execute(summary_query, (report_date,))

        summary_data = cursor.fetchone()

        # Generate summary report
        report_filename = f"/tmp/daily_summary_{report_date}.txt"

        with open(report_filename, 'w') as txtfile:
            txtfile.write("=" * 60 + "\n")
            txtfile.write(f"DAILY PAYMENTS SUMMARY REPORT - {report_date}\n")
            txtfile.write("=" * 60 + "\n\n")

            if summary_data:
                total_transactions = summary_data['total_transactions'] or 0
                approved_transactions = summary_data['approved_transactions'] or 0
                fraudulent_transactions = summary_data['fraudulent_transactions'] or 0
                approval_rate = (approved_transactions * 100 / total_transactions) if total_transactions else 0
                fraud_rate = (fraudulent_transactions * 100 / total_transactions) if total_transactions else 0

                txtfile.write(f"Date: {summary_data['full_date']} ({summary_data['day_name'].strip()})\n")
                txtfile.write(f"Weekend: {'Yes' if summary_data['is_weekend_day'] else 'No'}\n\n")

                txtfile.write("TRANSACTION METRICS:\n")
                txtfile.write(f"  Total Transactions: {total_transactions:,}\n")
                txtfile.write(f"  Total Volume: ${summary_data['total_volume_usd']:,.2f}\n")
                txtfile.write(f"  Average Transaction: ${summary_data['avg_transaction_amount']:,.2f}\n")
                txtfile.write(f"  Unique Merchants: {summary_data['unique_merchants']}\n\n")

                txtfile.write("SUCCESS METRICS:\n")
                txtfile.write(f"  Approved: {approved_transactions:,}\n")
                txtfile.write(f"  Declined: {summary_data['declined_transactions']:,}\n")
                txtfile.write(f"  Approval Rate: {approval_rate:.2f}%\n\n")

                txtfile.write("FRAUD METRICS:\n")
                txtfile.write(f"  Fraudulent Transactions: {fraudulent_transactions:,}\n")
                txtfile.write(f"  Fraud Volume: ${summary_data['fraudulent_volume_usd']:,.2f}\n")
                txtfile.write(f"  Fraud Rate: {fraud_rate:.2f}%\n")
                txtfile.write(f"  Average Risk Score: {summary_data['avg_risk_score']:.2f}\n\n")

                txtfile.write("CHANNEL BREAKDOWN:\n")
                txtfile.write(f"  POS: {summary_data['pos_transactions']:,}\n")
                txtfile.write(f"  Online: {summary_data['online_transactions']:,}\n")
                txtfile.write(f"  Mobile: {summary_data['mobile_transactions']:,}\n")
                txtfile.write(f"  ATM: {summary_data['atm_transactions']:,}\n\n")

                txtfile.write(f"Max Risk Score: {summary_data['max_risk_score']}\n")

            txtfile.write("\n" + "=" * 60 + "\n")
            txtfile.write("Report generated by Payments Data Platform\n")
            txtfile.write("=" * 60 + "\n")

        cursor.close()
        conn.close()

        print(f"Daily summary report generated: {report_filename}")
        return report_filename

def main():
    """Main function"""
    if len(sys.argv) < 3:
        print("Usage: python generate_reports.py <report_type> <date>")
        print("Report types: settlement, fraud, summary")
        print("Date format: YYYY-MM-DD")
        sys.exit(1)

    report_type = sys.argv[1]
    report_date = sys.argv[2]

    # Validate date format
    try:
        datetime.strptime(report_date, '%Y-%m-%d')
    except ValueError:
        print("Invalid date format. Use YYYY-MM-DD")
        sys.exit(1)

    generator = ReportGenerator()

    if report_type == "settlement":
        filename = generator.generate_settlement_report(report_date)
        print(f"Settlement report saved to: {filename}")
    elif report_type == "fraud":
        filename = generator.generate_fraud_report(report_date)
        print(f"Fraud report saved to: {filename}")
    elif report_type == "summary":
        filename = generator.generate_daily_summary_report(report_date)
        print(f"Daily summary report saved to: {filename}")
    else:
        print(f"Unknown report type: {report_type}")
        print("Valid types: settlement, fraud, summary")
        sys.exit(1)

if __name__ == "__main__":
    main()
