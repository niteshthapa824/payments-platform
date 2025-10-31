-- Payments Warehouse bootstrap schema

CREATE TABLE IF NOT EXISTS stg_payments (
    transaction_id TEXT PRIMARY KEY,
    event_ts TIMESTAMP,
    transaction_date DATE,
    processing_date DATE,
    processed_at TIMESTAMP,
    card_hash TEXT,
    merchant_id TEXT,
    amount NUMERIC(18,2),
    currency TEXT,
    mcc TEXT,
    channel TEXT,
    auth_result TEXT,
    location TEXT,
    merchant_country TEXT,
    merchant_city TEXT,
    risk_score INTEGER,
    risk_level TEXT,
    is_fraudulent BOOLEAN,
    fraud_flags TEXT,
    velocity_count INTEGER,
    decline_rate NUMERIC(10,2),
    bronze_batch_id TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_stg_payments_processing_date ON stg_payments(processing_date);
CREATE INDEX IF NOT EXISTS idx_stg_payments_merchant ON stg_payments(merchant_id);
CREATE INDEX IF NOT EXISTS idx_stg_payments_card ON stg_payments(card_hash);
CREATE INDEX IF NOT EXISTS idx_stg_payments_fraud ON stg_payments(is_fraudulent);

CREATE OR REPLACE VIEW vw_latest_payments AS
SELECT *
FROM stg_payments
ORDER BY processed_at DESC
LIMIT 1000;
