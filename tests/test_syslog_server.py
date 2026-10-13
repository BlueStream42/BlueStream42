import asyncio

import aiohttp
import pytest
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import (
    HttpWaitStrategy,
)

from bluestream42.ingester import LogEvent, syslog_server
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


@pytest.mark.asyncio
async def test_nginx_log_ingestion():
    nginx_config = rb"""
# this is the default nginx.conf
# except configured to send json-formatted
# access logs to the ingester over syslog

user  nginx;
worker_processes  auto;

error_log  /var/log/nginx/error.log notice;
pid        /run/nginx.pid;


events {
    worker_connections  1024;
}


http {
    include       /etc/nginx/mime.types;
    default_type  application/octet-stream;

    log_format  main  '$remote_addr - $remote_user [$time_local] "$request" '
                      '$status $body_bytes_sent "$http_referer" '
                      '"$http_user_agent" "$http_x_forwarded_for"';

    log_format json escape=json '{"remote_addr":"$remote_addr",'
                                '"remote_user":"$remote_user",'
                                '"time":"$time_iso8601",'
                                '"request":"$request",'
                                '"status":$status,'
                                '"body_bytes_sent":$body_bytes_sent,'
                                '"http_user_agent":"$http_user_agent",'
                                '"http_x_forwarded_for":"$http_x_forwarded_for"}';

    access_log  /var/log/nginx/access.log  main;
    access_log syslog:server=host.docker.internal:50514 json;

    sendfile        on;
    #tcp_nopush     on;

    keepalive_timeout  65;

    #gzip  on;

    include /etc/nginx/conf.d/*.conf;
}
"""
    host, port = ("0.0.0.0", 50514)
    queue = asyncio.Queue()
    transport, _ = await syslog_server.start_server(host, port, queue)

    try:
        with DockerContainer(
            "nginx",
            extra_hosts={"host.docker.internal": "host-gateway"},
        ) as nginx:
            nginx = nginx.with_copy_into_container(
                nginx_config, "/etc/nginx/nginx.conf"
            )
            nginx = nginx.with_bind_ports("80/tcp", 8080)
            nginx = nginx.waiting_for(HttpWaitStrategy(80, "/"))
            nginx.start()

            async with aiohttp.ClientSession() as session:
                print(f"{nginx.get_container_host_ip()}/test")
                async with session.get(
                    f"http://{nginx.get_container_host_ip()}:8080/test"
                ) as response:
                    print(await response.text())
                    print(nginx.get_logs())

                    msg = await queue.get()
                    log_event = LogEvent.from_json(msg.msg)
                    assert log_event.request == "GET / HTTP/1.1"
                    assert log_event.status == 200

                    msg = await queue.get()
                    log_event = LogEvent.from_json(msg.msg)
                    assert log_event.request == "GET /test HTTP/1.1"
                    assert log_event.status == 404
    finally:
        transport.close()
