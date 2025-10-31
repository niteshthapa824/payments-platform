#!/usr/bin/env python3
"""
Spark Structured Streaming job that builds near-real-time settlement and fraud reports.

The job consumes raw payment events from Kafka, applies lightweight validation and
fraud heuristics, and continuously writes CSV outputs for downstream monitoring.
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    concat,
    count,
    current_timestamp,
    date_format,
    from_json,
    lit,
    regexp_replace,
    sum,
    to_date,
    to_timestamp,
    udf,
    when,
    window,
)
from pyspark.sql.types import DoubleType, StructField, StructType, StringType

# ---------------------------------------------------------------------------
# Schemas and constants
# ---------------------------------------------------------------------------

PAYMENT_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("ts_event", StringType(), True),
        StructField("card_hash", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("mcc", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("auth_result", StringType(), True),
        StructField("location", StringType(), True),
    ]
)

FRAUD_RULES = {
    "high_amount_threshold": 10_000.0,
    "blacklisted_merchants": {"M99999", "M88888"},
    "high_risk_countries": {"NIGERIA", "IRAN", "NORTH KOREA"},
}

VALID_CURRENCIES = {"USD", "EUR", "GBP", "CAD", "AUD"}
HIGH_RISK_MCC = {"7995", "7800", "7801", "7802"}


def _normalize_amount(amount):
    """Attempt to coerce a numeric-ish input into a float; return NaN on failure."""
    try:
        return float(amount)
    except (TypeError, ValueError):
        return float("nan")


def _extract_country(location):
    """Extract the trailing country component from a free-text location field."""
    if not location:
        return "UNKNOWN"
    parts = str(location).split(",")
    if not parts:
        return "UNKNOWN"
    return parts[-1].strip().upper() or "UNKNOWN"


def validate_payment_event(
    transaction_id,
    ts_event,
    card_hash,
    merchant_id,
    amount,
    currency,
    mcc,
    channel,
    auth_result,
    location,
):
    """Perform baseline schema and content validation on an event."""
    required_values = (
        transaction_id,
        ts_event,
        card_hash,
        merchant_id,
        amount,
        currency,
        mcc,
        channel,
        auth_result,
        location,
    )
    if any(value is None for value in required_values):
        return False

    amount_value = _normalize_amount(amount)
    if amount_value != amount_value or amount_value < 0:
        return False

    currency_value = str(currency).upper().strip()
    if currency_value not in VALID_CURRENCIES:
        return False

    mcc_value = str(mcc).strip()
    if not (mcc_value.isdigit() and len(mcc_value) == 4):
        return False

    return True


def detect_fraud_event(
    transaction_id,
    ts_event,
    card_hash,
    merchant_id,
    amount,
    currency,
    mcc,
    channel,
    auth_result,
    location,
):
    """Apply stateless fraud detection heuristics derived from a single event."""
    fraud_flags: list[str] = []
    risk_score = 0

    amount_value = _normalize_amount(amount)
    if amount_value != amount_value:
        amount_value = 0.0

    if amount_value > FRAUD_RULES["high_amount_threshold"]:
        fraud_flags.append("HIGH_AMOUNT")
        risk_score += 50

    merchant_value = str(merchant_id).strip()
    if merchant_value in FRAUD_RULES["blacklisted_merchants"]:
        fraud_flags.append("BLACKLISTED_MERCHANT")
        risk_score += 80

    country = _extract_country(location)
    if country in FRAUD_RULES["high_risk_countries"]:
        fraud_flags.append("HIGH_RISK_COUNTRY")
        risk_score += 40

    channel_value = str(channel).upper().strip() if channel else "UNKNOWN"
    if channel_value not in {"POS", "ECOMMERCE", "ATM"}:
        fraud_flags.append("UNKNOWN_CHANNEL")
        risk_score += 10

    auth_value = str(auth_result).upper().strip() if auth_result else ""
    if auth_value == "DECLINED" and amount_value > 1000:
        fraud_flags.append("DECLINED_HIGH_AMOUNT")
        risk_score += 30

    if str(mcc).strip() in HIGH_RISK_MCC:
        fraud_flags.append("HIGH_RISK_MCC")
        risk_score += 20

    risk_score = min(risk_score, 100)

    return {
        "is_fraudulent": bool(fraud_flags),
        "fraud_flags": fraud_flags,
        "risk_score": risk_score,
    }


def calculate_merchant_fees(amount, merchant_category):
    """Approximate processing fees based on amount and merchant risk bucket."""
    amount_value = _normalize_amount(amount)
    if amount_value != amount_value:
        amount_value = 0.0

    category = str(merchant_category).upper().strip() if merchant_category else "LOW_RISK"
    if category == "HIGH_RISK":
        base_rate = 0.03
    elif category == "MEDIUM_RISK":
        base_rate = 0.025
    else:
        base_rate = 0.02

    fixed_fee = 0.30
    return (amount_value * base_rate) + fixed_fee


def merchant_category_from_mcc(mcc):
    """Map an MCC code to a simplified risk category."""
    mcc_value = str(mcc).strip() if mcc is not None else ""
    if mcc_value in HIGH_RISK_MCC:
        return "HIGH_RISK"
    if mcc_value.startswith(("5", "6")):
        return "MEDIUM_RISK"
    return "LOW_RISK"


# ---------------------------------------------------------------------------
# Streaming processor implementation
# ---------------------------------------------------------------------------

class PaymentReportGenerator:
    """Generates real-time settlement and fraud alert reports."""

    def __init__(self) -> None:
        self.spark = self._create_spark_session()
        self.checkpoint_path = "/opt/spark/checkpoints/reports"
        self.reports_path = "/opt/spark/reports"

        os.makedirs(self.checkpoint_path, exist_ok=True)
        os.makedirs(self.reports_path, exist_ok=True)

    @staticmethod
    def _create_spark_session() -> SparkSession:
        """Create a Spark session configured for streaming workloads."""
        return (
            SparkSession.builder.appName("PaymentReportGenerator")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.streaming.stopGracefullyOnShutdown", "true")
            .getOrCreate()
        )


    # ----------------------------------------------------------------- driver
    def process_reports_stream(self) -> None:
        """Main streaming processing function for reports."""
        print("Starting report generation streaming...")

        kafka_df = (
            self.spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:29092")
            .option("subscribe", "payments.raw")
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load()
        )

        parsed_df = kafka_df.select(
            from_json(col("value").cast("string"), PAYMENT_SCHEMA).alias("payment"),
            col("timestamp").alias("kafka_timestamp"),
        )

        flattened_df = parsed_df.filter(col("payment").isNotNull()).select("payment.*", "kafka_timestamp")

        is_valid_udf = udf(validate_payment_event, "boolean")
        detect_fraud_udf = udf(
            detect_fraud_event,
            "struct<is_fraudulent:boolean,fraud_flags:array<string>,risk_score:int>",
        )
        calculate_fees_udf = udf(calculate_merchant_fees, "double")
        get_merchant_category_udf = udf(merchant_category_from_mcc, "string")

        validated_df = (
            flattened_df.withColumn(
                "is_valid",
                is_valid_udf(
                    col("transaction_id"),
                    col("ts_event"),
                    col("card_hash"),
                    col("merchant_id"),
                    col("amount"),
                    col("currency"),
                    col("mcc"),
                    col("channel"),
                    col("auth_result"),
                    col("location"),
                ),
            )
            .withColumn(
                "fraud_detection",
                detect_fraud_udf(
                    col("transaction_id"),
                    col("ts_event"),
                    col("card_hash"),
                    col("merchant_id"),
                    col("amount"),
                    col("currency"),
                    col("mcc"),
                    col("channel"),
                    col("auth_result"),
                    col("location"),
                ),
            )
            .withColumn("processing_timestamp", current_timestamp())
        )

        processed_df = (
            validated_df.filter(col("is_valid") == True)  # pylint: disable=singleton-comparison
            .withColumn("is_fraudulent", col("fraud_detection.is_fraudulent"))
            .withColumn("fraud_flags", col("fraud_detection.fraud_flags"))
            .withColumn("risk_score", col("fraud_detection.risk_score"))
            .drop("fraud_detection", "is_valid")
            .withColumn("merchant_category", get_merchant_category_udf(col("mcc")))
            .withColumn("fees", calculate_fees_udf(col("amount"), col("merchant_category")))
            .withColumn("event_timestamp", to_timestamp(col("ts_event")))
            .withColumn("event_date", to_date(col("ts_event")))
            .withColumn("report_date", current_timestamp().cast("date"))
        )

        settlement_df = self._generate_settlement_report(processed_df)
        fraud_alerts_df = self._generate_fraud_alerts_report(processed_df)

        settlement_query = (
            settlement_df.writeStream.format("csv")
            .option("path", f"{self.reports_path}/settlement_reports")
            .option("checkpointLocation", f"{self.checkpoint_path}/settlement")
            .option("header", "true")
            .partitionBy("settlement_date")
            .outputMode("append")
            .start()
        )

        fraud_alerts_query = (
            fraud_alerts_df.writeStream.format("csv")
            .option("path", f"{self.reports_path}/fraud_alerts")
            .option("checkpointLocation", f"{self.checkpoint_path}/fraud_alerts")
            .option("header", "true")
            .partitionBy("alert_date")
            .outputMode("append")
            .start()
        )

        print("Report generation streaming started.")
        print("Settlement Reports -> /opt/spark/reports/settlement_reports/")
        print("Fraud Alerts -> /opt/spark/reports/fraud_alerts/")

        settlement_query.awaitTermination()
        fraud_alerts_query.awaitTermination()

    # --------------------------------------------------------------- helpers
    @staticmethod
    def _generate_settlement_report(df):
        """Aggregate approved transactions into a settlement view."""
        return (
            df.filter(col("auth_result") == "APPROVED")
            .where(col("event_timestamp").isNotNull())
            .withWatermark("event_timestamp", "5 minutes")
            .groupBy(
                col("merchant_id"),
                col("merchant_category"),
                col("currency"),
                window(col("event_timestamp"), "1 day").alias("settlement_window"),
            )
            .agg(
                count("*").alias("total_transactions"),
                sum("amount").alias("gross_amount"),
                sum("fees").alias("total_fees"),
                avg("amount").alias("avg_transaction_amount"),
            )
            .withColumn("net_settlement_amount", col("gross_amount") - col("total_fees"))
            .withColumn("success_rate_percent", lit(100.0))
            .withColumn("settlement_date", date_format(col("settlement_window.start"), "yyyy-MM-dd"))
            .withColumn("merchant_name", concat(lit("Merchant_"), col("merchant_id")))
            .select(
                col("merchant_id"),
                col("merchant_name"),
                col("currency"),
                col("total_transactions"),
                col("gross_amount"),
                col("total_fees"),
                col("net_settlement_amount"),
                col("success_rate_percent"),
                col("settlement_date"),
            )
        )

    @staticmethod
    def _generate_fraud_alerts_report(df):
        """Project fraud flags into a consumable alert feed."""
        return (
            df.filter(col("is_fraudulent") == True)  # pylint: disable=singleton-comparison
            .withColumn("alert_date", date_format(col("processing_timestamp"), "yyyy-MM-dd"))
            .withColumn("alert_timestamp", date_format(col("processing_timestamp"), "yyyy-MM-dd HH:mm:ss"))
            .withColumn(
                "fraud_flags_str",
                when(col("fraud_flags").isNotNull(), regexp_replace(col("fraud_flags").cast("string"), r"[\[\]]", ""))
                .otherwise(""),
            )
            .select(
                col("transaction_id"),
                col("merchant_id"),
                col("card_hash"),
                col("amount"),
                col("currency"),
                col("location"),
                col("risk_score"),
                col("fraud_flags_str").alias("fraud_flags"),
                col("alert_timestamp"),
                col("alert_date"),
                col("channel"),
                col("auth_result"),
            )
        )


def main() -> None:
    """Entry point."""
    PaymentReportGenerator().process_reports_stream()


if __name__ == "__main__":
    main()
