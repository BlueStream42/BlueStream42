import logging

import click
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

from bluestream42 import LOG_TOPIC_NAME

logger = logging.getLogger(__name__)

LOG_SCHEMA = StructType([
    StructField("time", StringType(), True),
    StructField("remote_addr", StringType(), True),
    StructField("remote_user", StringType(), True),
    StructField("request", StringType(), True),
    StructField("status", IntegerType(), True),
    StructField("body_bytes_sent", LongType(), True),
    StructField("http_user_agent", StringType(), True),
    StructField("http_x_forwarded_for", StringType(), True),
    StructField("_corrupt_record", StringType(), True)
])

def calculate_traffic_metrics(
    records: DataFrame,
    window_duration: str = "1 minute",
    watermark_delay: str = "2 minutes",
) -> DataFrame:
    valid_records = (
            records.filter(F.col("is_valid")).withWatermark("event_time", watermark_delay))

    return(
        valid_records.groupBy(
            F.window("event_time", window_duration)).agg(
                F.count("*").alias("request_count"),
                F.sum(
                    F.when(
                        F.col("status").between(500, 599), 1).otherwise(0)
                    ).alias("server_error_count"),
            ).withColumn(
                "server_error_rate",
                F.col("server_error_count")/F.col("request_count"),
        )
    )

def calculate_404_metrics(
    records: DataFrame,
    window_duration: str = "1 minute",
    watermark_delay: str = "2 minutes",
    ) -> DataFrame:
    valid_404_records = (
        records.filter(
            F.col("is_valid") & (F.col("status") == 404)
        )
        .withWatermark("event_time", watermark_delay)
    )

    return valid_404_records.groupBy(
        F.window("event_time", window_duration),
        F.col("remote_addr"),
    ).agg(
        F.count("*").alias("not_found_count")
    )

def validate_messages(messages: DataFrame) -> DataFrame:
    """Parse a string `message` column, retaining invalid rows for inspection."""
    parsed = messages.withColumn(
        "log", F.from_json("message", LOG_SCHEMA, {
            "mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record",
        }),
    ).select("message", "log.*")
    # NGINX ISO-8601 timestamps include an offset; tolerate fractional seconds.
    timestamp_shape = F.col("time").rlike(
        r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|[+-]\d{2}:\d{2})$"
    )
    parsed = parsed.withColumn(
        "event_time",
        F.when(timestamp_shape, F.try_to_timestamp(
            "time", F.lit("yyyy-MM-dd'T'HH:mm:ss[.SSSSSS]XXX"),
        )),
    )
    errors = [F.when(
        F.col("_corrupt_record").isNotNull(), F.lit("malformed_json_or_wrong_type"),
    )]
    for field in LOG_SCHEMA.fields:
        if field.name != "_corrupt_record":
            errors.append(F.when(
                F.col(field.name).isNull(), F.lit(f"missing_or_null:{field.name}"),
            ))
    for name in ("remote_addr", "request"):
        errors.append(F.when(
            F.trim(F.col(name)).isin("", "-"), F.lit(f"empty:{name}"),
        ))
    errors.extend([
        F.when(F.col("time").isNotNull() & F.col("event_time").isNull(),
               F.lit("invalid_timestamp")),
        F.when(~F.col("status").between(100, 599), F.lit("invalid_status")),
        F.when(F.col("body_bytes_sent") < 0, F.lit("negative_body_bytes_sent")),
    ])
    return parsed.withColumn(
        "validation_errors", F.filter(F.array(*errors), lambda error: error.isNotNull()),
    ).withColumn("is_valid", F.size("validation_errors") == 0)

def prepare_metric_messages(metrics: DataFrame) -> DataFrame:
    """Create a stable Kafka key and a JSON value for each metric update."""
    key_fields = [
        F.col("metric"),
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
    ]

    if "remote_addr" in metrics.columns:
        key_fields.append(F.col("remote_addr"))

    return metrics.select(
        F.to_json(F.struct(*key_fields)).alias("key"),
        F.to_json(
            F.struct(*[F.col(name) for name in metrics.columns])
        ).alias("value"),
    )

@click.command()
@click.option("--bootstrap-server", envvar="BOOTSTRAP_SERVER", default="localhost:9092")
def analyzer(bootstrap_server: str):
    spark = (
        SparkSession.builder
        .appName("BlueStream42Analyzer")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1",
        )
        .getOrCreate()
    )

    logger.info("Analyzer configured to use Kafka at %s", bootstrap_server)

    try:
        messages = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", bootstrap_server)
            .option("subscribe", LOG_TOPIC_NAME)
            .option("startingOffsets", "earliest")
            .load()
        )

        text_messages = messages.selectExpr("CAST(value AS STRING) AS message")

        structured_messages = validate_messages(text_messages)

        traffic_metrics = (
            calculate_traffic_metrics(structured_messages)
            .withColumn("high_traffic", F.col("request_count") > 100)
            .withColumn(
                "server_error_alert",
                (F.col("server_error_count") >= 5)
                & (F.col("server_error_rate") >= 0.10),
            )
            .withColumn("metric", F.lit("traffic"))
        )

        not_found_metrics = (
            calculate_404_metrics(structured_messages)
            .withColumn(
                "repeated_404_alert",
                F.col("not_found_count") >= 10,
            )
            .withColumn("metric", F.lit("404_by_client"))
        )

        # Keep parsed records visible for pipeline verification.
        (
            structured_messages.writeStream
            .queryName("validated_records")
            .format("console")
            .outputMode("append")
            .option("truncate", "false")
            .start()
        )
        # Publish metric updates for Kafka UI.
        for name, metrics in (
            ("traffic_metrics", traffic_metrics),
            ("not_found_metrics", not_found_metrics),
        ):
            (
                prepare_metric_messages(metrics).writeStream
                .queryName(name)
                .format("kafka")
                .option("kafka.bootstrap.servers", bootstrap_server)
                .option("topic", name)
                .option("checkpointLocation", f"/checkpoints/{name}")
                .outputMode("update")
                .trigger(processingTime="5 seconds")
                .start()
            )

        spark.streams.awaitAnyTermination()

    finally:
        for active_query in spark.streams.active:
            active_query.stop()
        spark.stop()