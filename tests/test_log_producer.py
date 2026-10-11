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
        log_event = LogEvent.from_json(
            '{"remote_addr":"172.18.0.1","remote_user":"{}","time":"2026-10-06T23:55:12+00:00","request":"GET / HTTP/1.1","status":200,"body_bytes_sent":896,"http_user_agent":"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/26.6.2 Safari/605.1.15","http_x_forwarded_for":""}'
        )
        log_producer.send(log_event)
        log_producer.flush()
        consumer_record = next(kafka_consumer)
        consumed_log_event = LogEvent.from_json(consumer_record.value.decode("utf-8"))
        assert log_event == consumed_log_event
    finally:
        log_producer.close()
        kafka_consumer.close()
