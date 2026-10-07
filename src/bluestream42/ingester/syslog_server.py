import asyncio
import logging
import re
from dataclasses import dataclass

logger = logging.getLogger(__name__)

syslog_re = re.compile(
    r"<(\d{1,3})>(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) ((?:\d\d)| \d) (\d\d):(\d\d):(\d\d) ([0-9a-zA-Z ]{0,32}). (.*)"
)


@dataclass
class SyslogMsg:
    pri: int
    month: str
    day: int
    hour: int
    min: int
    sec: int
    tag: str
    msg: str

    @staticmethod
    def parse_msg(bytes: bytes) -> SyslogMsg | None:
        try:
            s = bytes.decode("utf-8")
            m = syslog_re.match(s)
            if m is not None:
                pri = int(m.group(1))
                month = m.group(2)
                day = int(m.group(3))
                hour = int(m.group(4))
                min = int(m.group(5))
                sec = int(m.group(6))
                tag = m.group(7)
                msg = m.group(8)
                return SyslogMsg(pri, month, day, hour, min, sec, tag, msg)
            else:
                return None
        except UnicodeError:
            return None


class SyslogServerProtocol(asyncio.DatagramProtocol):
    __syslog_msg_queue: asyncio.Queue[SyslogMsg]

    def __init__(self, syslog_msg_queue: asyncio.Queue[SyslogMsg]):
        self.__syslog_msg_queue = syslog_msg_queue

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        logger.debug(f"Received msg from {addr}")
        msg = SyslogMsg.parse_msg(data)
        if msg is None:
            logger.warning(f"failed to decode syslog message from peer {addr}")
            return

        try:
            self.__syslog_msg_queue.put_nowait(msg)
        except asyncio.QueueFull:
            logger.warning("msg queue is full")


async def start_server(host: str, port: int, queue: asyncio.Queue[SyslogMsg]):
    loop = asyncio.get_running_loop()
    return await loop.create_datagram_endpoint(
        lambda: SyslogServerProtocol(queue), local_addr=(host, port)
    )
