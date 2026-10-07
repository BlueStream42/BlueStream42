import asyncio
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime

import click
from dataclasses_json import DataClassJsonMixin, config
from kafka import KafkaProducer
from kafka.producer.future import FutureRecordMetadata

from bluestream42 import LOG_TOPIC_NAME
from bluestream42.ingester import syslog_server

logger = logging.getLogger(__name__)


@dataclass
class LogEvent(DataClassJsonMixin):
    time: datetime = field(
        metadata=config(encoder=datetime.isoformat, decoder=datetime.fromisoformat)
    )
    remote_addr: str
    remote_user: str
    request: str
    status: int
    body_bytes_sent: int
    http_user_agent: str
    http_x_forwarded_for: str


class LogProducer:
    __producer: KafkaProducer

    def __init__(self, bootstrap_servers: list[str] | str) -> None:
        logger.info(f"Connecting to Kafka: {bootstrap_servers}")
        self.__producer = KafkaProducer(bootstrap_servers=bootstrap_servers)

    def send(self, log_event: LogEvent) -> FutureRecordMetadata:
        logger.debug("Sending log event to Kafka")
        return self.__producer.send(LOG_TOPIC_NAME, log_event.to_json().encode("utf-8"))

    def flush(self) -> None:
        self.__producer.flush()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def close(self) -> None:
        self.__producer.close()


async def _run(log_producer: LogProducer, host: str, port: int):
    queue = asyncio.Queue(maxsize=4096)
    transport, _ = await syslog_server.start_server(host, port, queue)
    print(f"Listening on {host}:{port}", flush=True)

    try:
        while (syslog_msg := await queue.get()) != None:
            try:
                log_event = LogEvent.from_json(syslog_msg.msg)
            except json.JSONDecodeError, KeyError:
                continue

            log_producer.send(log_event)
    finally:
        transport.close()


@click.command()
@click.option("--bootstrap-server", envvar="BOOTSTRAP_SERVER", default="localhost:9092")
@click.option("--host", default="0.0.0.0")
@click.option("--port", type=int, default=514)
def ingester(bootstrap_server, host: str, port: int):
    with LogProducer(bootstrap_server) as log_producer:
        asyncio.run(_run(log_producer, host, port))
