# Daily Outputs - Payments Data Platform

## Overview

The payments data platform generates multiple daily outputs for operational and compliance purposes:

1. **Settlement Report CSV** - Financial settlement data for merchants
2. **Fraud Alerts Report CSV** - High-risk transactions requiring review
3. **Daily Summary Report** - Executive summary of platform activity

## Settlement Report

### Purpose
Provides daily settlement information for merchants, including transaction volumes, fees, and net settlement amounts.

### File Format
```
settlement_report_YYYY-MM-DD.csv
```

### Columns
| Column | Type | Description |
|--------|------|-------------|
| merchant_id | VARCHAR(20) | Unique merchant identifier |
| merchant_name | VARCHAR(100) | Merchant business name |
| currency_code | VARCHAR(3) | Settlement currency |
| total_transactions | INTEGER | Number of transactions processed |
| gross_amount | DECIMAL(15,2) | Total transaction volume before fees |
| total_fees | DECIMAL(15,2) | Processing fees charged |
| net_settlement_amount | DECIMAL(15,2) | Final settlement amount after fees |
| success_rate_percent | DECIMAL(5,2) | Transaction success rate percentage |
| settlement_date | DATE | Date of settlement |

### Sample Data
```csv
merchant_id,merchant_name,currency_code,total_transactions,gross_amount,total_fees,net_settlement_amount,success_rate_percent,settlement_date
M98765,Amazon,USD,15420,2847293.45,71407.34,2775886.11,96.23,2024-01-15
M87654,Walmart,USD,8934,1654321.87,41458.05,1612863.82,94.78,2024-01-15
M76543,Uber,USD,5672,892345.23,22358.63,870026.60,97.12,2024-01-15
```

### Generation Process
1. **Data Source**: `fact_settlement_daily` table
2. **Calculation**: Aggregates transactions by merchant and currency
3. **Fee Structure**: 2.5% + $0.30 per transaction
4. **Schedule**: Daily at 2:00 AM (previous day's data)

### Access Location
```
/reports/settlement_report_YYYY-MM-DD.csv
```

## Fraud Alerts Report

### Purpose
Identifies high-risk transactions that require manual review by fraud analysts.

### File Format
```
fraud_alerts_YYYY-MM-DD.csv
```

### Columns
| Column | Type | Description |
|--------|------|-------------|
| transaction_id | VARCHAR(50) | Unique transaction identifier |
| transaction_date | DATE | Date of transaction |
| merchant_id | VARCHAR(20) | Merchant identifier |
| merchant_name | VARCHAR(100) | Merchant business name |
| card_hash | VARCHAR(64) | Hashed card number (for privacy) |
| amount_usd | DECIMAL(15,2) | Transaction amount in USD |
| risk_score | DECIMAL(5,4) | Fraud risk score (0.0-1.0) |
| is_fraudulent | BOOLEAN | Confirmed fraudulent transaction |
| fraud_signals | TEXT | Comma-separated list of fraud signals |
| signal_details | TEXT | Detailed description of fraud indicators |

### Sample Data
```csv
transaction_id,transaction_date,merchant_id,merchant_name,card_hash,amount_usd,risk_score,is_fraudulent,fraud_signals,signal_details
TXN_20240115_001,2024-01-15,M99999,Test Merchant,abc123...,15000.00,0.95,true,"HIGH_AMOUNT,CROSS_BORDER","Transaction amount exceeds threshold; Rapid international usage detected"
TXN_20240115_002,2024-01-15,M87654,Walmart,def456...,2500.00,0.78,false,"VELOCITY,HIGH_DECLINE_RATE","High frequency transactions detected; Card has high decline rate pattern"
TXN_20240115_003,2024-01-15,M76543,Uber,ghi789...,45000.00,0.92,true,"HIGH_AMOUNT,BLACKLISTED_MERCHANT","Transaction amount exceeds threshold; Transaction with blacklisted merchant"
```

### Risk Thresholds
- **Critical**: risk_score > 0.9 → Immediate investigation required
- **High**: risk_score > 0.7 → Review within 1 hour
- **Medium**: risk_score > 0.5 → Review within 4 hours
- **Low**: risk_score ≤ 0.5 → Monitor for patterns

### Generation Process
1. **Data Source**: `fact_transactions` and `fact_fraud_signals` tables
2. **Filtering**: Only transactions with risk_score > 0.6
3. **Enrichment**: Joins with merchant and card dimensions
4. **Schedule**: Daily at 3:00 AM (previous day's data)

### Access Location
```
/reports/fraud_alerts_YYYY-MM-DD.csv
```

## Daily Summary Report

### Purpose
Executive-level summary of platform performance and key metrics.

### File Format
```
daily_summary_YYYY-MM-DD.txt
```

### Content Structure
```
=== Daily Processing Summary ===
Date: 2024-01-15
Processing Time: 2024-01-16 03:00:00

=== Settlement Summary ===
Total Merchants: 45, Total Volume: $12,847,392.18, Total Fees: $321,184.80, Net Settlement: $12,526,207.38

=== Fraud Summary ===
Total Transactions: 23,847, High Risk (>0.8): 127, Medium Risk (0.5-0.8): 892

=== Platform Health ===
- Kafka Lag: 0 messages
- PostgreSQL Connections: 12/100
- Spark Workers: 2/2 active
- DBT Tests: 15/15 passed

=== Top Risk Merchants ===
1. M99999 (Test Merchant): 23 flagged transactions, $45,000 total
2. M87654 (Walmart): 15 flagged transactions, $28,500 total
3. M76543 (Uber): 12 flagged transactions, $32,000 total

=== System Alerts ===
- High decline rate detected for card ending in ...7890
- Unusual cross-border activity spike in UK region
- Settlement processing delay for EUR currency
```

### Generation Process
1. **Data Sources**: Multiple tables (transactions, settlements, fraud signals)
2. **Metrics Calculation**: Aggregates key performance indicators
3. **Health Checks**: Verifies system component status
4. **Schedule**: Daily at 4:00 AM (after settlement and fraud reports)

### Access Location
```
/reports/daily_summary_YYYY-MM-DD.txt
```



### Retention Policy
- **Daily Reports**: 90 days
- **Summary Reports**: 1 year
- **Failed Reports**: 30 days with retry attempts

### Archive Process
```bash
# Manual archiving (if needed)
mkdir -p /reports/archive/$(date +%Y-%m)
mv /reports/*$(date +%Y-%m-%d)* /reports/archive/$(date +%Y-%m)/

# Automatic cleanup (runs daily)
find /reports -name "*.csv" -mtime +90 -delete
find /reports -name "*.txt" -mtime +365 -delete
```

## Report Delivery

### Automated Distribution
- **Email**: Settlement reports sent to finance team
- **SFTP**: Fraud reports uploaded to compliance system
- **API**: Summary data pushed to executive dashboard

### Manual Access
- **Web Interface**: All reports available via internal portal
- **Direct Download**: Files accessible via shared network drive
- **Database Query**: Raw data available for custom reporting

## Report Validation

### Data Quality Checks
```sql
-- Verify settlement totals match transaction data
SELECT
    SUM(total_amount_usd) as settlement_total,
    (SELECT SUM(amount_usd) FROM fact_transactions_enriched
     WHERE DATE(ts_event) = '2024-01-15') as transaction_total
FROM fact_settlement_daily
WHERE settlement_date = '2024-01-15';

-- Check fraud alert counts
SELECT COUNT(*) as reported_fraud_alerts
FROM fraud_alerts_2024_01_15
WHERE risk_score > 0.8;
```

### Reconciliation Process
1. **Cross-check**: Settlement amounts vs. transaction totals
2. **Validation**: Fraud alert counts vs. database records
3. **Notification**: Alert finance/compliance teams of discrepancies
4. **Investigation**: Root cause analysis for data mismatches

## Alert Procedures

### Settlement Issues
1. **Volume Mismatch**: >5% difference between expected/actual settlement
2. **Missing Merchants**: Merchants without settlement records
3. **Currency Errors**: Exchange rate calculation issues

### Fraud Detection Issues
1. **No Alerts**: No fraud signals generated despite suspicious activity
2. **False Positives**: High volume of legitimate transactions flagged
3. **Processing Delays**: Fraud review queue backlog

### Platform Issues
1. **Data Delays**: Bronze/Silver processing behind schedule
2. **Resource Constraints**: High CPU/memory usage
3. **Network Issues**: Connectivity problems between components

## Performance Metrics

### Daily KPIs
- **Settlement Accuracy**: 99.9%+ match rate
- **Fraud Detection Rate**: >95% of actual fraud caught
- **Processing Time**: <2 hours for complete pipeline
- **System Uptime**: 99.5%+ availability

### Weekly Reporting
- **Trend Analysis**: Week-over-week performance changes
- **Capacity Planning**: Resource utilization patterns
- **Issue Tracking**: Recurring problems and resolutions

## Troubleshooting

### Common Issues
1. **Missing Reports**: Check Airflow DAG status and logs
2. **Data Discrepancies**: Verify ETL pipeline completion
3. **Performance Issues**: Monitor system resources and scale as needed

### Support Contacts
- **Technical Issues**: devops@company.com
- **Data Quality**: data-team@company.com
- **Fraud Analysis**: fraud-team@company.com
- **Business Reports**: finance@company.com

This comprehensive reporting system ensures operational visibility, regulatory compliance, and data-driven decision making across the payments platform.
