import logging
from dataclasses import dataclass, field
from datetime import datetime

import click
from dataclasses_json import DataClassJsonMixin, config
from kafka import KafkaProducer
from kafka.producer.future import FutureRecordMetadata

from bluestream42 import LOG_TOPIC_NAME

logger = logging.getLogger(__name__)


@dataclass
class LogEvent(DataClassJsonMixin):
    time: datetime = field(
        metadata=config(encoder=datetime.isoformat, decoder=datetime.fromisoformat)
    )


class LogProducer:
    __producer: KafkaProducer

    def __init__(self, bootstrap_servers: list[str] | str) -> None:
        logger.info(f"Connecting to Kafka: {bootstrap_servers}")
        self.__producer = KafkaProducer(bootstrap_servers=bootstrap_servers)

    def send(self, log_event: LogEvent) -> FutureRecordMetadata:
        logger.info("Sending log event to Kafka")
        return self.__producer.send(LOG_TOPIC_NAME, log_event.to_json().encode("utf-8"))

    def flush(self) -> None:
        self.__producer.flush()

    def close(self) -> None:
        self.__producer.close()


@click.command()
@click.argument("bootstrap-server", envvar="BOOTSTRAP_SERVER")
def ingester(bootstrap_server: str):
    log_producer = LogProducer(bootstrap_server)
    log_event = LogEvent.from_json('{"time": "2026-10-03T20:33:18Z"}')
    log_producer.send(log_event)
    log_producer.close()
