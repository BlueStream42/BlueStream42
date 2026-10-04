import pytest
from kafka import KafkaConsumer
from testcontainers.community.kafka import KafkaContainer

from bluestream42 import LOG_TOPIC_NAME
from bluestream42.ingester import LogEvent, LogProducer

kafka = KafkaContainer()


@pytest.fixture(scope="module", autouse=True)
def setup(request):
    kafka.start()

    def stop():
        kafka.stop()

    request.addfinalizer(stop)


def test_send():
    """Test that the LogProducer.send method round-trips correctly"""

    log_producer = LogProducer(kafka.get_bootstrap_server())
    kafka_consumer = KafkaConsumer(
        LOG_TOPIC_NAME,
        bootstrap_servers=kafka.get_bootstrap_server(),
        auto_offset_reset="earliest",
        group_id="test-group",
    )
    try:
        log_event = LogEvent.from_json('{"time": "2026-10-03T20:33:18Z"}')
        log_producer.send(log_event)
        log_producer.flush()
        consumer_record = next(kafka_consumer)
        consumed_log_event = LogEvent.from_json(consumer_record.value.decode("utf-8"))
        assert log_event == consumed_log_event
    finally:
        log_producer.close()
        kafka_consumer.close()
