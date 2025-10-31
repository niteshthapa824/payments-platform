# Fraud Detection Rules - Payments Data Platform

## Overview

The fraud detection system uses multiple rule types to identify potentially fraudulent transactions in real-time. Rules are applied during the Silver layer processing and results are stored in `fact_fraud_signals` table.

## Rule Categories

### 1. High Amount Rule
**Purpose**: Detect unusually large transactions that may indicate fraud or testing.

**Logic**:
```sql
-- Flag if amount > 10,000 for any merchant
SELECT transaction_key, 'HIGH_AMOUNT' as signal_type,
       'Transaction amount exceeds threshold' as signal_description,
       CASE WHEN amount_usd > 10000 THEN 0.9 ELSE 0.0 END as confidence_score
FROM fact_transactions
WHERE amount_usd > 10000;
```

**Example**:
- Transaction: $15,000 Amazon purchase
- **Result**: Flagged with 90% confidence
- **Action**: Manual review required

### 2. Velocity Rule
**Purpose**: Detect rapid-fire transactions that may indicate card testing or automated attacks.

**Logic**:
```sql
-- Flag if the same card_hash has more than 5 transactions in 1 minute
WITH card_velocity AS (
    SELECT card_key,
           COUNT(*) as transaction_count,
           MIN(ts_event) as first_txn,
           MAX(ts_event) as last_txn
    FROM fact_transactions
    WHERE ts_event >= NOW() - INTERVAL '1 minute'
    GROUP BY card_key
    HAVING COUNT(*) > 5
)
SELECT ft.transaction_key, 'VELOCITY' as signal_type,
       'High frequency transactions detected' as signal_description,
       CASE
           WHEN cv.transaction_count > 10 THEN 0.95
           WHEN cv.transaction_count > 7 THEN 0.8
           ELSE 0.6
       END as confidence_score
FROM fact_transactions ft
JOIN card_velocity cv ON ft.card_key = cv.card_key;
```

**Example**:
- Card: `abc123...` makes 8 transactions in 45 seconds across different merchants
- **Result**: Flagged with 80% confidence
- **Action**: Temporary card hold, customer verification

### 3. Cross-border Rule
**Purpose**: Detect suspicious international usage patterns.

**Logic**:
```sql
-- If the same card_hash is used in two different countries within 10 minutes
WITH country_changes AS (
    SELECT card_key,
           location_key,
           ts_event,
           LAG(location_key) OVER (PARTITION BY card_key ORDER BY ts_event) as prev_location,
           LAG(ts_event) OVER (PARTITION BY card_key ORDER BY ts_event) as prev_ts
    FROM fact_transactions ft
    JOIN dim_location dl ON ft.location_key = dl.location_key
    WHERE ts_event >= NOW() - INTERVAL '10 minutes'
),
cross_border AS (
    SELECT card_key,
           COUNT(*) as country_changes
    FROM country_changes
    WHERE prev_location IS NOT NULL
      AND location_key != prev_location
      AND (ts_event - prev_ts) <= INTERVAL '10 minutes'
    GROUP BY card_key
    HAVING COUNT(*) >= 2
)
SELECT ft.transaction_key, 'CROSS_BORDER' as signal_type,
       'Rapid international usage detected' as signal_description,
       CASE
           WHEN cb.country_changes >= 3 THEN 0.9
           ELSE 0.7
       END as confidence_score
FROM fact_transactions ft
JOIN cross_border cb ON ft.card_key = cb.card_key;
```

**Example**:
- Card used in USA at 10:00 AM, then in UK at 10:05 AM
- **Result**: Flagged with 70% confidence
- **Action**: Multi-factor authentication required

### 4. Blacklisted Merchant Rule
**Purpose**: Block transactions from known fraudulent merchants.

**Logic**:
```sql
-- Flag if merchant_id is in blacklist table
SELECT ft.transaction_key, 'BLACKLISTED_MERCHANT' as signal_type,
       'Transaction with blacklisted merchant' as signal_description,
       0.95 as confidence_score  -- High confidence for blacklisted merchants
FROM fact_transactions ft
JOIN dim_merchant dm ON ft.merchant_key = dm.merchant_key
WHERE dm.is_blacklisted = TRUE;
```

**Example**:
- Transaction with merchant ID `M99999` (known fraud ring)
- **Result**: Flagged with 95% confidence
- **Action**: Immediate transaction decline

### 5. Decline Rate Rule
**Purpose**: Detect cards that have high failure rates, indicating potential fraud attempts.

**Logic**:
```sql
-- If a card has > 50% declined transactions in the last 10 attempts
WITH card_stats AS (
    SELECT card_key,
           COUNT(*) as total_attempts,
           SUM(CASE WHEN auth_result = 'DECLINED' THEN 1 ELSE 0 END) as declined_count,
           ROUND(
               (SUM(CASE WHEN auth_result = 'DECLINED' THEN 1 ELSE 0 END) / COUNT(*)::FLOAT) * 100, 2
           ) as decline_rate_percent
    FROM fact_transactions
    WHERE ts_event >= NOW() - INTERVAL '1 hour'
    GROUP BY card_key
    HAVING COUNT(*) >= 10
)
SELECT ft.transaction_key, 'HIGH_DECLINE_RATE' as signal_type,
       'Card has high decline rate pattern' as signal_description,
       CASE
           WHEN cs.decline_rate_percent > 80 THEN 0.9
           WHEN cs.decline_rate_percent > 60 THEN 0.7
           ELSE 0.5
       END as confidence_score
FROM fact_transactions ft
JOIN card_stats cs ON ft.card_key = cs.card_key
WHERE cs.decline_rate_percent > 50;
```

**Example**:
- Card attempted 15 transactions, 12 were declined (80% decline rate)
- **Result**: Flagged with 90% confidence
- **Action**: Card suspension, fraud investigation

## Risk Scoring Algorithm

### Combined Risk Score
Each transaction receives a composite risk score based on all applicable rules:

```sql
-- Calculate composite risk score
UPDATE fact_transactions
SET risk_score = (
    SELECT GREATEST(
        COALESCE(MAX(confidence_score), 0),
        -- Apply rule weighting
        (SELECT AVG(confidence_score) FROM fact_fraud_signals WHERE transaction_key = fact_transactions.transaction_key)
    )
)
WHERE risk_score IS NULL;
```

### Risk Categories
- **LOW**: 0.0 - 0.3 (Normal transactions)
- **MEDIUM**: 0.3 - 0.7 (Enhanced monitoring)
- **HIGH**: 0.7 - 1.0 (Manual review required)

## 🚨 Alert Thresholds

### Real-time Alerts
- **High Risk**: risk_score > 0.8 → Immediate alert to fraud team
- **Medium Risk**: risk_score > 0.6 → Queue for review within 1 hour
- **Pattern Detection**: Multiple low-confidence signals → Enhanced monitoring

### Response Times
- **Critical**: < 5 minutes (potential major fraud)
- **High**: < 15 minutes (suspicious patterns)
- **Medium**: < 1 hour (enhanced monitoring)

## Rule Management

### Adding New Rules
```sql
-- Add new rule to fact_fraud_signals
INSERT INTO fact_fraud_signals (transaction_key, signal_type, signal_description, confidence_score)
SELECT transaction_key, 'NEW_RULE_TYPE', 'Description', calculated_confidence
FROM fact_transactions
WHERE [new_rule_condition];
```

### Updating Rule Parameters
```sql
-- Adjust velocity rule threshold
UPDATE system_config
SET config_value = '3'  
WHERE config_key = 'velocity_threshold_per_minute';
```

### Rule Performance Monitoring
```sql
-- Monitor rule effectiveness
SELECT signal_type,
       COUNT(*) as flagged_transactions,
       AVG(confidence_score) as avg_confidence,
       COUNT(CASE WHEN is_confirmed_fraud THEN 1 END) as confirmed_fraud
FROM fact_fraud_signals
GROUP BY signal_type
ORDER BY flagged_transactions DESC;
```

## Rule Tuning Guidelines

### False Positive Reduction
1. **Adjust thresholds**: Increase amount limits for legitimate high-value merchants
2. **Add exceptions**: Whitelist known good customers for velocity rules
3. **Time windows**: Adjust time windows based on merchant type (e.g., longer for travel)

### False Negative Reduction
1. **Lower thresholds**: More sensitive detection for high-risk scenarios
2. **Add rules**: Implement new detection patterns
3. **Machine learning**: Use historical data to improve rule parameters

## Operational Procedures

### Daily Rule Review
```bash
# Check rule performance
docker exec payments-postgres psql -U payments_user -d payments_warehouse -c "
SELECT signal_type, COUNT(*) as count, AVG(confidence_score) as avg_score
FROM fact_fraud_signals
WHERE detected_at >= CURRENT_DATE
GROUP BY signal_type;
"
```

### Rule Updates
```bash
# Deploy rule changes
# 1. Update rule definitions in PostgreSQL
# 2. Test in staging environment
# 3. Deploy to production
# 4. Monitor for false positives/negatives
# 5. Adjust thresholds as needed
```

### Emergency Rule Overrides
```sql
-- Temporarily disable problematic rule
UPDATE fact_fraud_signals
SET confidence_score = 0
WHERE signal_type = 'VELOCITY'
  AND detected_at >= NOW() - INTERVAL '1 hour';

-- Re-enable rule
UPDATE fact_fraud_signals
SET confidence_score = original_score
WHERE signal_type = 'VELOCITY'
  AND detected_at >= NOW();
```

## Rule Effectiveness Metrics

### Key Performance Indicators
- **Detection Rate**: Percentage of actual fraud caught
- **False Positive Rate**: Legitimate transactions incorrectly flagged
- **Response Time**: Average time to investigate alerts
- **Prevention Rate**: Fraud prevented vs. total fraud attempts

### Monthly Reporting
```sql
-- Generate fraud rule effectiveness report
SELECT
    DATE_TRUNC('month', detected_at) as month,
    signal_type,
    COUNT(*) as alerts_generated,
    COUNT(CASE WHEN is_confirmed_fraud THEN 1 END) as confirmed_fraud,
    ROUND(
        (COUNT(CASE WHEN is_confirmed_fraud THEN 1 END) / COUNT(*)::FLOAT) * 100, 2
    ) as effectiveness_rate
FROM fact_fraud_signals
WHERE detected_at >= DATE_TRUNC('month', CURRENT_DATE - INTERVAL '1 month')
GROUP BY DATE_TRUNC('month', detected_at), signal_type
ORDER BY month DESC, effectiveness_rate DESC;
```

This comprehensive fraud detection system provides multiple layers of protection while maintaining operational efficiency and minimizing false positives.
