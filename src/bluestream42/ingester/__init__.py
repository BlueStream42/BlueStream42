from dataclasses import dataclass, field
from datetime import datetime

from dataclasses_json import DataClassJsonMixin, config
from kafka import KafkaProducer
from kafka.producer.future import FutureRecordMetadata

from bluestream42 import LOG_TOPIC_NAME


@dataclass
class LogEvent(DataClassJsonMixin):
    time: datetime = field(
        metadata=config(encoder=datetime.isoformat, decoder=datetime.fromisoformat)
    )


class LogProducer:
    __producer: KafkaProducer

    def __init__(self, bootstrap_servers: list[str] | str) -> None:
        self.__producer = KafkaProducer(bootstrap_servers=bootstrap_servers)

    def send(self, log_event: LogEvent) -> FutureRecordMetadata:
        return self.__producer.send(LOG_TOPIC_NAME, log_event.to_json().encode("utf-8"))

    def flush(self) -> None:
        self.__producer.flush()

    def close(self) -> None:
        self.__producer.close()
