#!/usr/bin/env python3
"""
Batch transformation for the Silver layer.

Reads validated Bronze parquet files, deduplicates by transaction_id,
standardises data types, enriches fraud features, and writes the curated
dataset to the Silver zone. Designed to be triggered hourly by Airflow.
"""

import argparse
import os
import shutil
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, Optional, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    lit,
    lower,
    regexp_extract,
    regexp_replace,
    size,
    to_date,
    trim,
    upper,
    when,
    year,
    month,
    dayofmonth,
    array_join,
)
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

BRONZE_PATH = os.getenv("BRONZE_PATH", "/opt/spark/work/bronze/payments")
SILVER_PATH = os.getenv("SILVER_PATH", "/opt/spark/work/silver/payments")


class SilverProcessor:
    """Encapsulates Bronze -> Silver transformations."""

    def __init__(self, spark: SparkSession, process_date: Optional[str] = None) -> None:
        self.spark = spark
        self.process_date = process_date or (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d")

    def run(self) -> Dict[str, int]:
        bronze_df = self._read_bronze()
        if bronze_df is None or bronze_df.rdd.isEmpty():
            print(f"No Bronze data found for date {self.process_date}")
            return {"input_records": 0, "output_records": 0, "duplicates_removed": 0}

        input_count = bronze_df.count()
        deduped_df, duplicates_removed = self._deduplicate(bronze_df, input_count)
        curated_df = self._transform(deduped_df)
        record_count = curated_df.count()
        self._write_silver(curated_df)

        print(f"Silver processing complete for {self.process_date}: {record_count} records written")
        return {
            "input_records": input_count,
            "output_records": record_count,
            "duplicates_removed": duplicates_removed,
        }

    # ---------------------------------------------------------------- Helpers
    def _read_bronze(self) -> Optional[DataFrame]:
        """Read Bronze partition(s) for the requested processing date."""
        year_part, month_part, day_part = self.process_date.split("-")
        partition_path = os.path.join(
            BRONZE_PATH,
            f"event_year={int(year_part)}",
            f"event_month={int(month_part)}",
            f"event_day={int(day_part)}",
        )

        try:
            print(f"Reading Bronze data from {partition_path}")
            return self.spark.read.parquet(partition_path)
        except Exception as exc:  # pylint: disable=broad-except
            print(f"Unable to read Bronze data for {self.process_date}: {exc}")
            return None

    def _deduplicate(self, df: DataFrame, input_count: int) -> Tuple[DataFrame, int]:
        """Remove duplicated transaction_ids keeping the latest record."""
        window_spec = Window.partitionBy("transaction_id").orderBy(col("processing_timestamp").desc())
        ranked = df.withColumn("row_number", row_number().over(window_spec))
        deduped = ranked.filter(col("row_number") == 1).drop("row_number")
        deduped_count = deduped.count()
        duplicates_removed = max(input_count - deduped_count, 0)
        if duplicates_removed > 0:
            print(f"Removed {duplicates_removed} duplicate transactions")
        return deduped, duplicates_removed

    def _transform(self, df: DataFrame) -> DataFrame:
        """Standardise and enrich the Bronze data for analytics consumption."""
        curated = (
            df.withColumn("transaction_date", to_date(col("event_ts")))
            .withColumn("processing_date", lit(self.process_date))
            .withColumn("processed_at", current_timestamp())
            .withColumn("channel", upper(trim(col("channel"))))
            .withColumn("currency", upper(trim(col("currency"))))
            .withColumn("merchant_id", trim(col("merchant_id")))
            .withColumn("card_hash", trim(col("card_hash")))
            .withColumn(
                "risk_level",
                when(col("risk_score") >= 80, lit("HIGH"))
                .when(col("risk_score") >= 50, lit("MEDIUM"))
                .otherwise(lit("LOW")),
            )
            .withColumn(
                "fraud_flags_str",
                when(size(col("fraud_flags")) > 0, array_join(col("fraud_flags"), "|")).otherwise(lit("")),
            )
            .withColumn(
                "merchant_country",
                upper(trim(col("country"))),
            )
            .withColumn(
                "merchant_city",
                trim(regexp_extract(col("location"), r"^([^,]+)", 1)),
            )
            .withColumn(
                "auth_result",
                upper(trim(col("auth_result"))),
            )
            .withColumn(
                "mcc",
                regexp_replace(trim(col("mcc")), r"[^0-9]", ""),
            )
            .withColumn("event_year", year(col("event_ts")))
            .withColumn("event_month", month(col("event_ts")))
            .withColumn("event_day", dayofmonth(col("event_ts")))
        )

        # Drop fields no longer needed downstream
        curated = curated.drop("validation_reason")

        return curated

    def _write_silver(self, df: DataFrame) -> None:
        """Write curated data partitioned by processing_date."""
        output_path = os.path.join(SILVER_PATH, "transactions")
        target_partition = os.path.join(output_path, f"processing_date={self.process_date}")

        # Ensure existing partition and staging directories are removed to avoid rename conflicts.
        jvm = self.spark._jvm  # type: ignore[attr-defined]
        hadoop_conf = self.spark._jsc.hadoopConfiguration()  # type: ignore[attr-defined]
        fs = jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)

        target_path = jvm.org.apache.hadoop.fs.Path(target_partition)
        if fs.exists(target_path):
            fs.delete(target_path, True)

        target_path_str = os.path.join(output_path, f"processing_date={self.process_date}")
        target_path_local = Path(target_path_str)
        if target_path_local.exists():
            shutil.rmtree(target_path_str, ignore_errors=True)
        target_path_local.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(target_path_local, 0o777)
        except PermissionError:
            print(f"Skipping chmod for {target_path_local}: insufficient permissions")

        output_dir = jvm.org.apache.hadoop.fs.Path(output_path)
        if not fs.exists(output_dir):
            fs.mkdirs(output_dir)
        if fs.exists(output_dir):
            status_list = fs.listStatus(output_dir)
            for status in status_list:
                name = status.getPath().getName()
                if name.startswith(".spark-"):
                    fs.delete(status.getPath(), True)

        (
            df.write.mode("overwrite")
            .parquet(target_path_str)
        )
        print(f"Silver dataset refreshed at {target_path_str}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Bronze to Silver batch processor")
    parser.add_argument(
        "--date",
        dest="process_date",
        help="Processing date (YYYY-MM-DD). Defaults to yesterday.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = (
        SparkSession.builder.appName("payments-silver-processor")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    processor = SilverProcessor(spark, args.process_date)
    summary = processor.run()
    print(f"Summary: {summary}")

    spark.stop()


if __name__ == "__main__":
    main()
