import asyncio

import pytest

from bluestream42.ingester import syslog_server
from bluestream42.ingester.syslog_server import SyslogMsg


def test_parse_syslog_msg():
    msg = SyslogMsg.parse_msg(
        b'<190>Oct  6 23:55:12 365a47cd117f nginx: {"remote_addr":"172.18.0.1","remote_user":"{}","time":"2026-10-06T23:55:12+00:00","request":"GET / HTTP/1.1","status":200,"body_bytes_sent":896,"http_user_agent":"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/26.6.2 Safari/605.1.15","http_x_forwarded_for":""}'
    )
    assert msg == SyslogMsg(
        pri=190,
        month="Oct",
        day=6,
        hour=23,
        min=55,
        sec=12,
        tag="365a47cd117f nginx",
        msg='{"remote_addr":"172.18.0.1","remote_user":"{}","time":"2026-10-06T23:55:12+00:00","request":"GET / HTTP/1.1","status":200,"body_bytes_sent":896,"http_user_agent":"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/26.6.2 Safari/605.1.15","http_x_forwarded_for":""}',
    )


async def _send_datagram(host: str, port: int, data: bytes):
    class ClientProtocol(asyncio.DatagramProtocol):
        def __init__(self, data: bytes, on_connection_lost: asyncio.Future[bool]):
            self.data = data
            self.on_connection_lost = on_connection_lost

        def connection_made(self, transport):
            self.transport = transport
            self.transport.sendto(self.data)
            self.transport.close()

        def connection_lost(self, exc):
            self.on_connection_lost.set_result(True)

    loop = asyncio.get_event_loop()
    on_connection_lost = loop.create_future()
    transport, _ = await loop.create_datagram_endpoint(
        lambda: ClientProtocol(data, on_connection_lost), remote_addr=(host, port)
    )
    try:
        await on_connection_lost
    finally:
        transport.close()


@pytest.mark.asyncio
async def test_syslog_server():
    host, port = ("localhost", 50514)
    queue = asyncio.Queue()
    transport, _ = await syslog_server.start_server(host, port, queue)

    try:
        for _ in range(20):
            await _send_datagram(
                host,
                port,
                b'<190>Oct  6 23:55:12 365a47cd117f nginx: {"remote_addr":"172.18.0.1","remote_user":"{}","time":"2026-10-06T23:55:12+00:00","request":"GET / HTTP/1.1","status":200,"body_bytes_sent":896,"http_user_agent":"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/26.6.2 Safari/605.1.15","http_x_forwarded_for":""}',
            )
        print("Sent messages", flush=True)
        for _ in range(20):
            msg = await asyncio.wait_for(queue.get(), timeout=1.0)
            assert msg == SyslogMsg(
                pri=190,
                month="Oct",
                day=6,
                hour=23,
                min=55,
                sec=12,
                tag="365a47cd117f nginx",
                msg='{"remote_addr":"172.18.0.1","remote_user":"{}","time":"2026-10-06T23:55:12+00:00","request":"GET / HTTP/1.1","status":200,"body_bytes_sent":896,"http_user_agent":"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/26.6.2 Safari/605.1.15","http_x_forwarded_for":""}',
            )
        assert queue.empty()
    finally:
        transport.close()
