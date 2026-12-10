"""Data-contract rules as pure DataFrame transformations.

Kept separate from the streaming job so the exact same logic can be unit-tested on batch DataFrames
(see tests/test_spark_validation.py) without Kafka, MinIO or a streaming query.
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

UUID_REGEX = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
ACCOUNT_REGEX = r"^ACC-[0-9]{5}$"
CURRENCY_REGEX = r"^[A-Za-z]{3}$"
VALID_STATUSES = ["APPROVED", "DECLINED", "PENDING"]
MAX_AMOUNT = 100000.0

# Timestamp is read as a string and cast explicitly: it tolerates ISO-8601 with 'Z' and microseconds.
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("account_id", StringType()),
    StructField("merchant_category", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("status", StringType()),
    StructField("event_timestamp", StringType()),
])


def parse_events(bronze_df: DataFrame) -> DataFrame:
    """Parse `raw_payload` into typed columns.

    Input needs: kafka_key, raw_payload, kafka_ingested_at.
    Adds `unparseable` (from_json produced no struct at all).
    """
    return (
        bronze_df.withColumn("data", F.from_json("raw_payload", EVENT_SCHEMA))
        .select(
            "kafka_key",
            "raw_payload",
            "kafka_ingested_at",
            F.col("data").isNull().alias("unparseable"),
            F.col("data.event_id").alias("event_id"),
            F.col("data.account_id").alias("account_id"),
            F.col("data.merchant_category").alias("merchant_category"),
            F.col("data.amount").alias("amount"),
            F.col("data.currency").alias("currency"),
            F.col("data.status").alias("status"),
            F.to_timestamp(F.col("data.event_timestamp")).alias("event_timestamp"),
        )
    )


def validity_condition() -> Column:
    # coalesce(..., false): a NULL in any term must mean "invalid", never "silently dropped".
    return F.coalesce(
        F.col("event_id").rlike(UUID_REGEX)
        & F.col("account_id").rlike(ACCOUNT_REGEX)
        & F.col("merchant_category").isNotNull()
        & F.col("amount").isNotNull()
        & ~F.isnan(F.col("amount"))
        & (F.col("amount") > 0)
        & (F.col("amount") <= MAX_AMOUNT)
        & F.col("currency").rlike(CURRENCY_REGEX)
        & F.col("status").isin(*VALID_STATUSES)
        & F.col("event_timestamp").isNotNull(),
        F.lit(False),
    )


def add_validity(parsed_df: DataFrame) -> DataFrame:
    return parsed_df.withColumn("is_valid", validity_condition())


def error_reason() -> Column:
    all_fields_null = (
        F.col("event_id").isNull()
        & F.col("account_id").isNull()
        & F.col("amount").isNull()
        & F.col("event_timestamp").isNull()
    )
    return (
        F.when(F.col("unparseable") | all_fields_null, F.lit("MALFORMED_JSON"))
        .otherwise(F.lit("CONTRACT_VIOLATION"))
    )
