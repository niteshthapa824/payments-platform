#!/usr/bin/env python3
"""
Standalone CSV Report Generator
Generates sample Settlement Report CSV and Fraud Alerts Report CSV
"""

import csv
import json
import os
from datetime import datetime, timedelta

# Create reports directory
REPORTS_DIR = "reports"
os.makedirs(REPORTS_DIR, exist_ok=True)

# Sample data
SAMPLE_MERCHANTS = [
    {
        "merchant_id": "M98765",
        "merchant_name": "Amazon",
        "currency": "USD",
        "total_transactions": 15420,
        "gross_amount": 2847293.45,
        "total_fees": 71407.34,
        "net_settlement_amount": 2775886.11,
        "success_rate_percent": 96.23,
        "settlement_date": "2024-01-15"
    }
]

SAMPLE_FRAUD_ALERTS = [
    {
        "transaction_id": "TXN_001",
        "merchant_id": "M98765",
        "card_hash": "card_abc123",
        "amount": 1500.00,
        "currency": "USD",
        "location": "New York, NY, USA",
        "risk_score": 85,
        "fraud_flags": "HIGH_AMOUNT|ROUND_AMOUNT_SUSPICIOUS",
        "alert_timestamp": "2024-01-15 14:30:22",
        "alert_date": "2024-01-15",
        "channel": "ONLINE",
        "auth_result": "APPROVED"
    }
]

def generate_settlement_report():
    """Generate Settlement Report CSV"""
    filename = f"{REPORTS_DIR}/settlement_report_{datetime.now().strftime('%Y-%m-%d')}.csv"

    with open(filename, 'w', newline='', encoding='utf-8') as csvfile:
        fieldnames = [
            'merchant_id', 'merchant_name', 'currency_code', 'total_transactions',
            'gross_amount', 'total_fees', 'net_settlement_amount',
            'success_rate_percent', 'settlement_date'
        ]
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        writer.writeheader()

        for merchant in SAMPLE_MERCHANTS:
            row = {
                'merchant_id': merchant['merchant_id'],
                'merchant_name': merchant['merchant_name'],
                'currency_code': merchant['currency'],
                'total_transactions': merchant['total_transactions'],
                'gross_amount': merchant['gross_amount'],
                'total_fees': merchant['total_fees'],
                'net_settlement_amount': merchant['net_settlement_amount'],
                'success_rate_percent': merchant['success_rate_percent'],
                'settlement_date': merchant['settlement_date']
            }
            writer.writerow(row)

    print(f"[OK] Generated Settlement Report: {filename}")
    return filename

def generate_fraud_alerts_report():
    """Generate Fraud Alerts Report CSV"""
    filename = f"{REPORTS_DIR}/fraud_alerts_{datetime.now().strftime('%Y-%m-%d_%H-%M-%S')}.csv"

    with open(filename, 'w', newline='', encoding='utf-8') as csvfile:
        fieldnames = [
            'transaction_id', 'merchant_id', 'card_hash', 'amount', 'currency',
            'location', 'risk_score', 'fraud_flags', 'alert_timestamp',
            'alert_date', 'channel', 'auth_result'
        ]
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        writer.writeheader()

        for alert in SAMPLE_FRAUD_ALERTS:
            writer.writerow(alert)

    print(f"[OK] Generated Fraud Alerts Report: {filename}")
    return filename

def main():
    print("[INFO] Generating sample CSV reports...")
    print()

    # Generate reports
    settlement_file = generate_settlement_report()
    fraud_file = generate_fraud_alerts_report()

    print()
    print("[INFO] Generated files:")
    print(f"  - Settlement Report: {settlement_file}")
    print(f"  - Fraud Alerts Report: {fraud_file}")
    print()
    print("[OK] Reports demonstrate the exact format your streaming system will produce!")

if __name__ == "__main__":
    main()
