"""Spark Structured Streaming job: Kafka -> Bronze (raw) / Silver (clean, deduplicated) / DLQ.

Bronze : every Kafka record, untouched, as JSON files partitioned by ingest date.
Silver : validated + watermarked + deduplicated events as Parquet partitioned by event date.
DLQ    : records that are unparseable or violate the data contract, sent back to Kafka.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from validation import add_validity, error_reason, parse_events

# --------------------------------------------------------------------------- config
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
SOURCE_TOPIC = os.getenv("SOURCE_TOPIC", "payment-events")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "dlq-events")

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "admin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "password123")

BRONZE_BUCKET = os.getenv("BRONZE_BUCKET", "bronze")
SILVER_BUCKET = os.getenv("SILVER_BUCKET", "silver")
CHECKPOINT_BUCKET = os.getenv("CHECKPOINT_BUCKET", "checkpoints")

# Must be >= the producer's maximum lateness (15 min) or late events are silently dropped.
WATERMARK_DELAY = os.getenv("WATERMARK_DELAY", "20 minutes")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "15 seconds")  # also avoids tiny files
MAX_OFFSETS_PER_TRIGGER = os.getenv("MAX_OFFSETS_PER_TRIGGER", "5000")

BRONZE_PATH = f"s3a://{BRONZE_BUCKET}/payments"
SILVER_PATH = f"s3a://{SILVER_BUCKET}/payments"
CHECKPOINT_ROOT = f"s3a://{CHECKPOINT_BUCKET}"


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("PulseFlowStreamProcessor")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", SOURCE_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .load()
    )

    # ---------------------------------------------------------------- 1. Bronze
    bronze_df = raw_stream.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_payload"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ingested_at"),
    ).withColumn("ingest_date", F.to_date("kafka_ingested_at"))

    bronze_query = (
        bronze_df.writeStream.queryName("bronze")
        .format("json")
        .partitionBy("ingest_date")
        .option("path", BRONZE_PATH)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/bronze_payments")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    # ------------------------------------------------- 2. Parse & validate contract
    parsed_df = add_validity(parse_events(bronze_df))

    # ------------------------------------------------------ 3. Dead-letter queue
    dlq_df = parsed_df.filter(~F.col("is_valid")).select(
        F.coalesce(F.col("kafka_key"), F.lit("dlq")).alias("key"),
        F.to_json(
            F.struct(
                F.col("raw_payload"),
                F.col("kafka_ingested_at"),
                error_reason().alias("error_reason"),
                F.current_timestamp().alias("dlq_at"),
            )
        ).alias("value"),
    )

    dlq_query = (
        dlq_df.writeStream.queryName("dlq")
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", DLQ_TOPIC)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/dlq_payments")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    # ------------------------------- 4. Silver: watermark + dedup -> partitioned Parquet
    silver_df = (
        parsed_df.filter(F.col("is_valid"))
        .select(
            "event_id",
            "account_id",
            "merchant_category",
            "amount",
            F.upper(F.col("currency")).alias("currency"),
            "status",
            "event_timestamp",
            "kafka_ingested_at",
        )
        .withWatermark("event_timestamp", WATERMARK_DELAY)
        # Unlike dropDuplicates(["event_id"]), this expires state once the watermark passes,
        # so state does not grow without bound.
        .dropDuplicatesWithinWatermark(["event_id"])
        .withColumn("event_date", F.to_date("event_timestamp"))
    )

    silver_query = (
        silver_df.writeStream.queryName("silver")
        .format("parquet")
        .partitionBy("event_date")
        .option("path", SILVER_PATH)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/silver_payments")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    names = [q.name for q in (bronze_query, dlq_query, silver_query)]
    print(f"Streaming queries started: {names}", flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
