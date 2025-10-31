#!/usr/bin/env python3
"""
Structured Streaming job for the Bronze layer.

Responsibilities:
* Consume JSON payment events from Kafka (`payments.raw`).
* Validate the event schema and route invalid messages to `payments.deadletter`.
* Apply fraud detection heuristics (high amount, velocity, cross-border, etc.).
* Persist valid, enriched records as partitioned Parquet files (Bronze zone).
"""

import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    array,
    coalesce,
    col,
    count,
    current_timestamp,
    element_at,
    expr,
    from_json,
    lag,
    lit,
    month,
    size,
    split,
    sum as sum_,
    to_date,
    to_timestamp,
    trim,
    upper,
    when,
    year,
    dayofmonth,
)
from pyspark.sql.types import (
    StructField,
    StructType,
    StringType,
    DoubleType,
)
from pyspark.sql.window import Window

# -----------------------------------------------------------------------------
# Configuration constants
# -----------------------------------------------------------------------------
VALID_CURRENCIES = ["USD", "EUR", "GBP", "CAD", "AUD"]
BLACKLISTED_MERCHANTS = ["M99999", "M88888"]
HIGH_RISK_COUNTRIES = ["Nigeria", "Iran", "North Korea"]

HIGH_AMOUNT_THRESHOLD = 10_000.0
VELOCITY_WINDOW_SECONDS = 60
VELOCITY_THRESHOLD = 5
DECLINE_RATE_THRESHOLD = 50.0
MAX_CROSS_BORDER_GAP_SECONDS = 600  # 10 minutes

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


class PaymentBronzeProcessor:
    """Encapsulates the Bronze streaming logic."""

    def __init__(self) -> None:
        self.spark = self._create_spark_session()

        self.kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
        self.raw_topic = os.getenv("RAW_TOPIC", "payments.raw")
        self.dead_letter_topic = os.getenv("DEADLETTER_TOPIC", "payments.deadletter")

        self.bronze_path = os.getenv("BRONZE_PATH", "/opt/spark/work/bronze/payments")
        self.checkpoint_path = os.getenv("BRONZE_CHECKPOINT_PATH", "/opt/spark/checkpoints/bronze")

        os.makedirs(self.bronze_path, exist_ok=True)
        os.makedirs(self.checkpoint_path, exist_ok=True)

    @staticmethod
    def _create_spark_session() -> SparkSession:
        return (
            SparkSession.builder.appName("payments-bronze-processor")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.streaming.stopGracefullyOnShutdown", "true")
            .getOrCreate()
        )

    # ------------------------------------------------------------------ public
    def process_stream(self) -> None:
        """Attach the Kafka source to a foreachBatch sink."""
        raw_stream = (
            self.spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self.kafka_bootstrap)
            .option("subscribe", self.raw_topic)
            .option("startingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load()
        )

        query = (
            raw_stream.writeStream.foreachBatch(self._process_batch)
            .option("checkpointLocation", self.checkpoint_path)
            .start()
        )

        print("Bronze processor streaming query started.")
        query.awaitTermination()

    # ----------------------------------------------------------------- helpers
    def _process_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        """Process a micro-batch as a static DataFrame."""
        if batch_df.rdd.isEmpty():
            return

        parsed_df = (
            batch_df.select(
                from_json(col("value").cast("string"), PAYMENT_SCHEMA).alias("payment"),
                col("timestamp").alias("kafka_timestamp"),
            )
            .filter(col("payment").isNotNull())
            .select("payment.*", "kafka_timestamp")
        )

        if parsed_df.rdd.isEmpty():
            return

        valid_df, invalid_df = self._clean_and_validate(parsed_df, batch_id)

        if invalid_df is not None and not invalid_df.rdd.isEmpty():
            self._write_dead_letter(invalid_df)

        if valid_df is not None and not valid_df.rdd.isEmpty():
            self._write_valid_records(valid_df, batch_id)

    def _clean_and_validate(self, df: DataFrame, batch_id: int) -> tuple[DataFrame, DataFrame]:
        """Return (valid_df, invalid_df) after schema validation."""
        base_df = (
            df.withColumn("transaction_id", trim(col("transaction_id")))
            .withColumn("card_hash", trim(col("card_hash")))
            .withColumn("merchant_id", trim(col("merchant_id")))
            .withColumn("currency", upper(trim(col("currency"))))
            .withColumn("channel", upper(trim(col("channel"))))
            .withColumn("auth_result", upper(trim(col("auth_result"))))
            .withColumnRenamed("ts_event", "ts_event_raw")
            .withColumn("event_ts", to_timestamp(col("ts_event_raw"), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
            .withColumn("processing_timestamp", current_timestamp())
            .withColumn("batch_id", lit(f"bronze_batch_{batch_id:08d}"))
            .withColumn(
                "country",
                trim(element_at(split(col("location"), ","), -1)),
            )
        )

        validity = (
            col("transaction_id").isNotNull()
            & col("event_ts").isNotNull()
            & col("card_hash").isNotNull()
            & col("merchant_id").isNotNull()
            & col("amount").isNotNull()
            & (col("amount") >= 0)
            & col("currency").isin(VALID_CURRENCIES)
            & col("mcc").rlike("^[0-9]{4}$")
            & col("channel").isin("POS", "ONLINE", "MOBILE", "ATM")
            & col("auth_result").isin("APPROVED", "DECLINED", "PENDING")
        )

        valid_df = base_df.filter(validity)
        invalid_df = (
            base_df.filter(~validity)
            .withColumn("validation_reason", lit("SCHEMA_VALIDATION_FAILED"))
            .select(
                "transaction_id",
                "ts_event_raw",
                "card_hash",
                "merchant_id",
                "amount",
                "currency",
                "mcc",
                "channel",
                "auth_result",
                "location",
                "validation_reason",
            )
        )

        if valid_df.rdd.isEmpty():
            return None, invalid_df

        enriched_df = self._apply_fraud_rules(valid_df).withColumn(
            "validation_reason", lit(None).cast("string")
        )

        return enriched_df, invalid_df

    def _apply_fraud_rules(self, df: DataFrame) -> DataFrame:
        """Enrich the DataFrame with fraud heuristics."""
        df = df.withColumn("event_date", to_date(col("event_ts")))
        df = df.withColumn("event_year", year(col("event_ts")))
        df = df.withColumn("event_month", month(col("event_ts")))
        df = df.withColumn("event_day", dayofmonth(col("event_ts")))
        df = df.withColumn("event_epoch", col("event_ts").cast("long"))

        velocity_window = (
            Window.partitionBy("card_hash")
            .orderBy(col("event_epoch"))
            .rangeBetween(-VELOCITY_WINDOW_SECONDS, 0)
        )
        df = df.withColumn("velocity_count", count(lit(1)).over(velocity_window))

        attempt_window = (
            Window.partitionBy("card_hash")
            .orderBy(col("event_epoch"))
            .rowsBetween(-9, 0)
        )
        df = df.withColumn("attempt_count", count(lit(1)).over(attempt_window))
        df = df.withColumn(
            "decline_count",
            sum_(when(col("auth_result") == "DECLINED", lit(1)).otherwise(lit(0))).over(
                attempt_window
            ),
        )
        df = df.withColumn(
            "decline_rate",
            when(col("attempt_count") > 0, (col("decline_count") / col("attempt_count")) * 100.0).otherwise(
                lit(0.0)
            ),
        )

        ordering_window = Window.partitionBy("card_hash").orderBy(col("event_epoch"))
        df = df.withColumn("prev_country", lag("country").over(ordering_window))
        df = df.withColumn("prev_event_epoch", lag("event_epoch").over(ordering_window))

        df = df.withColumn("is_high_amount", col("amount") > lit(HIGH_AMOUNT_THRESHOLD))
        df = df.withColumn("is_velocity_flag", col("velocity_count") > lit(VELOCITY_THRESHOLD))
        df = df.withColumn("is_blacklisted", col("merchant_id").isin(BLACKLISTED_MERCHANTS))
        df = df.withColumn("is_high_risk_country", col("country").isin(HIGH_RISK_COUNTRIES))
        df = df.withColumn(
            "is_cross_border",
            when(
                col("prev_country").isNotNull()
                & col("country").isNotNull()
                & (col("prev_country") != col("country"))
                & (col("event_epoch") - col("prev_event_epoch") <= lit(MAX_CROSS_BORDER_GAP_SECONDS)),
                lit(True),
            ).otherwise(lit(False)),
        )
        df = df.withColumn("is_high_decline_rate", col("decline_rate") > lit(DECLINE_RATE_THRESHOLD))

        df = df.withColumn(
            "fraud_flag_candidates",
            array(
                when(col("is_high_amount"), lit("HIGH_AMOUNT")),
                when(col("is_velocity_flag"), lit("VELOCITY")),
                when(col("is_blacklisted"), lit("BLACKLISTED_MERCHANT")),
                when(col("is_cross_border"), lit("CROSS_BORDER")),
                when(col("is_high_risk_country"), lit("HIGH_RISK_COUNTRY")),
                when(col("is_high_decline_rate"), lit("DECLINE_RATE")),
            ),
        )
        df = df.withColumn(
            "fraud_flags",
            expr("filter(fraud_flag_candidates, x -> x is not null)"),
        ).drop("fraud_flag_candidates")
        df = df.withColumn("fraud_flag_count", size(col("fraud_flags")))

        risk_score = (
            when(col("is_high_amount"), lit(60)).otherwise(lit(0))
            + when(col("is_velocity_flag"), lit(25)).otherwise(lit(0))
            + when(col("is_blacklisted"), lit(30)).otherwise(lit(0))
            + when(col("is_cross_border"), lit(20)).otherwise(lit(0))
            + when(col("is_high_risk_country"), lit(20)).otherwise(lit(0))
            + when(col("is_high_decline_rate"), lit(15)).otherwise(lit(0))
        )

        df = df.withColumn("risk_score", when(risk_score > 100, lit(100)).otherwise(risk_score.cast("int")))
        df = df.withColumn(
            "is_fraudulent",
            coalesce(col("fraud_flag_count"), lit(0)) > lit(0),
        ).drop("fraud_flag_count")

        # Drop helper columns not required downstream
        df = df.drop("attempt_count", "decline_count", "prev_country", "prev_event_epoch", "event_epoch")

        # Rename ts_event_raw back to ts_event for downstream consistency
        df = df.withColumnRenamed("ts_event_raw", "ts_event")

        return df

    def _write_valid_records(self, df: DataFrame, batch_id: int) -> None:
        """Persist valid records to the Bronze Parquet sink."""
        record_count = df.count()
        if record_count == 0:
            return

        df.write.mode("append").partitionBy("event_year", "event_month", "event_day").parquet(self.bronze_path)
        try:
            partitions = (
                df.select("event_year", "event_month", "event_day")
                .dropna()
                .distinct()
                .collect()
            )
        except Exception as exc:  # pylint: disable=broad-except
            print(f"Unable to enumerate partitions for permission fix: {exc}")
            partitions = []

        base_path = Path(self.bronze_path)
        for part in partitions:
            year_part = f"event_year={int(part['event_year'])}"
            month_part = f"event_month={int(part['event_month'])}"
            day_part = f"event_day={int(part['event_day'])}"
            partition_path = base_path / year_part / month_part / day_part
            for path in {base_path, partition_path.parent.parent, partition_path.parent, partition_path}:
                if path is None or not path.exists():
                    continue
                try:
                    os.chmod(path, 0o777)
                except PermissionError:
                    print(f"Skipping chmod for {path}: insufficient permissions")

        print(f"Wrote {record_count} records to Bronze for batch {batch_id} -> {self.bronze_path}")

    def _write_dead_letter(self, df: DataFrame) -> None:
        """Publish invalid events to the dead-letter Kafka topic."""
        payload = df.select(
            coalesce(col("transaction_id").cast("string"), lit("UNKNOWN_TRANSACTION")).alias("key"),
            col("ts_event_raw").alias("ts_event"),
            *[col(c) for c in ["card_hash", "merchant_id", "amount", "currency", "mcc", "channel", "auth_result", "location", "validation_reason"]],
        ).selectExpr(
            "key",
            "to_json(named_struct('transaction_id', key, 'ts_event', ts_event, 'card_hash', card_hash, "
            "'merchant_id', merchant_id, 'amount', amount, 'currency', currency, 'mcc', mcc, 'channel', channel, "
            "'auth_result', auth_result, 'location', location, 'validation_reason', validation_reason)) as value",
        )

        payload.write.format("kafka").option("kafka.bootstrap.servers", self.kafka_bootstrap).option(
            "topic", self.dead_letter_topic
        ).save()


def main() -> None:
    PaymentBronzeProcessor().process_stream()


if __name__ == "__main__":
    main()
