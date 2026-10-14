import logging

import click
from pyspark.sql import SparkSession

from bluestream42 import LOG_TOPIC_NAME

logger = logging.getLogger(__name__)


@click.command()
@click.option("--bootstrap-server", envvar="BOOTSTRAP_SERVER", default="localhost:9092")
def analyzer(bootstrap_server: str):
    spark = (
        SparkSession.builder
        .appName("BlueStream42Analyzer")
        .master("local[2]")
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

        query = (
            text_messages.writeStream
            .format("console")
            .outputMode("append")
            .option("truncate", "false")
            .start()
        )

        query.awaitTermination()

    finally:
        spark.stop()