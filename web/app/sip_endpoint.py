"""asyncio UDP 传输层：收包解析、按报文发送。"""
from __future__ import annotations

import asyncio
import logging
from typing import Callable

from sipkit.sipmsg import SipMessage, parse_message, serialize_message

log = logging.getLogger("dutydial.sip")

# on_message(msg, addr, raw_bytes)
MessageCallback = Callable[[SipMessage, tuple[str, int], bytes], None]


class SIPEndpoint:
    def __init__(self, host: str, port: int, on_message: MessageCallback | None = None):
        self.host = host
        self.port = port
        self.on_message = on_message
        self.transport: asyncio.DatagramTransport | None = None
        self._protocol: _UDPProtocol | None = None

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        self._protocol = _UDPProtocol(self)
        self.transport, _ = await loop.create_datagram_endpoint(
            lambda: self._protocol, local_addr=(self.host, self.port)
        )
        log.info("SIP/UDP listening on %s:%s", self.host, self.port)

    def close(self) -> None:
        if self.transport is not None:
            self.transport.close()
            self.transport = None

    def send(self, msg: SipMessage, addr: tuple[str, int]) -> bytes:
        """序列化并发送；返回实际发出的字节（用于信令日志）。"""
        if self.transport is None:
            raise RuntimeError("SIP endpoint not started")
        data = serialize_message(msg)
        self.transport.sendto(data, addr)
        return data


class _UDPProtocol(asyncio.DatagramProtocol):
    def __init__(self, endpoint: SIPEndpoint):
        self.endpoint = endpoint

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        try:
            msg = parse_message(data)
        except Exception:  # noqa: BLE001 - 演示栈不能因坏包退出
            log.exception("failed to parse SIP datagram from %s", addr)
            return
        if self.endpoint.on_message is not None:
            try:
                self.endpoint.on_message(msg, addr, data)
            except Exception:  # noqa: BLE001
                log.exception("on_message callback failed")

    def error_received(self, exc: Exception) -> None:
        log.warning("SIP UDP transport error: %r", exc)

    def connection_lost(self, exc: Exception | None) -> None:
        log.warning("SIP UDP connection lost: %r", exc)
