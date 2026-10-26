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

        query = (
            structured_messages.writeStream
            .format("console")
            .outputMode("append")
            .option("truncate", "false")
            .start()
        )

        query.awaitTermination()

    finally:
        spark.stop()
