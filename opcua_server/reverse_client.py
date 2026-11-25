"""
로컬/중앙 검증용 Reverse Connect Client (listen → ReverseHello 수신 → Session).

asyncua Client 는 dial-out 만 지원하므로, TCP 를 listen 한 뒤 ReverseHello 를 받고
같은 소켓으로 Hello / SecureChannel / Session 을 이어 간다.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from asyncua import Client
from asyncua.client.ua_client import UASocketProtocol, UaClient
from asyncua.common.shortcuts import Shortcuts
from asyncua.crypto import security_policies

from opcua_server.reverse_hello import ReverseHello, reverse_hello_from_binary

logger = logging.getLogger(__name__)


class _ReverseUASocketProtocol(UASocketProtocol):
    def __init__(
        self,
        hello_future: asyncio.Future[ReverseHello],
        timeout: float = 4.0,
        security_policy: security_policies.SecurityPolicy | None = None,
    ) -> None:
        super().__init__(
            timeout,
            security_policy or security_policies.SecurityPolicyNone(),
        )
        self._hello_future = hello_future
        self._pending = b""
        self._transport_raw: asyncio.Transport | None = None
        self._activated = False

    def connection_made(self, transport: asyncio.Transport) -> None:  # type: ignore[override]
        # ReverseHello 를 받을 때까지 Client handshake 를 시작하지 않는다.
        self._transport_raw = transport

    def connection_lost(self, exc: Exception | None) -> None:
        from asyncua.client.ua_client import UASocketState

        if not self._hello_future.done():
            self._hello_future.set_exception(ConnectionError(exc or "connection lost before ReverseHello"))
        if self._activated:
            super().connection_lost(exc)
        else:
            self.transport = None
            self.state = UASocketState.CLOSED

    def data_received(self, data: bytes) -> None:
        if self._activated:
            super().data_received(data)
            return
        self._pending += data
        if len(self._pending) < 8:
            return
        size = int.from_bytes(self._pending[4:8], "little")
        if len(self._pending) < size:
            return
        try:
            rhe = reverse_hello_from_binary(self._pending[:size])
        except Exception as exc:
            if not self._hello_future.done():
                self._hello_future.set_exception(exc)
            if self._transport_raw is not None:
                self._transport_raw.close()
            return
        rest = self._pending[size:]
        self._pending = b""
        assert self._transport_raw is not None
        super().connection_made(self._transport_raw)
        self._activated = True
        if not self._hello_future.done():
            self._hello_future.set_result(rhe)
        if rest:
            super().data_received(rest)


class _ReverseUaClient(UaClient):
    def __init__(self, timeout: float, listen_host: str, listen_port: int) -> None:
        super().__init__(timeout)
        self.listen_host = listen_host
        self.listen_port = listen_port
        self._server: asyncio.AbstractServer | None = None
        self._hello_future: asyncio.Future[ReverseHello] | None = None

    async def start_listen(self) -> asyncio.Future[ReverseHello]:
        loop = asyncio.get_running_loop()
        self._hello_future = loop.create_future()

        def factory() -> _ReverseUASocketProtocol:
            assert self._hello_future is not None
            self.protocol = _ReverseUASocketProtocol(
                self._hello_future,
                timeout=self._timeout,
                security_policy=self.security_policy,
            )
            self.protocol.pre_request_hook = self._pre_request_hook
            self.protocol.on_connection_lost = self._on_transport_lost
            self.protocol.is_session_closing = self._is_session_closing
            return self.protocol

        self._server = await loop.create_server(factory, self.listen_host, self.listen_port)
        if self.listen_port == 0 and self._server.sockets:
            sockname = self._server.sockets[0].getsockname()
            self.listen_host = sockname[0]
            self.listen_port = sockname[1]
        logger.info("OPC UA reverse client listening on %s:%s", self.listen_host, self.listen_port)
        return self._hello_future

    async def stop_listen(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None


class ReverseListenClient(Client):
    """
    중앙(또는 로컬 테스트)에서 reverse connect 를 받는 Client.

    사용:
        client = ReverseListenClient("opc.tcp://127.0.0.1:4840/edge/", listen_port=4841)
        await client.start()
        # Session 활성. browse/read 가능
        await client.disconnect()
    """

    def __init__(
        self,
        url: str,
        *,
        timeout: float = 10.0,
        listen_host: str = "0.0.0.0",
        listen_port: int = 4841,
        reverse_hello_timeout: float | None = 30.0,
    ) -> None:
        super().__init__(url=url, timeout=timeout)
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.reverse_hello_timeout = reverse_hello_timeout
        self.uaclient = _ReverseUaClient(timeout, listen_host, listen_port)
        self.uaclient.pre_request_hook = self._wait_until_ready
        self.nodes = Shortcuts(self.uaclient.session)
        self.last_reverse_hello: ReverseHello | None = None

    async def start(self) -> ReverseHello:
        from urllib.parse import urlparse

        hello_fut = await self.uaclient.start_listen()
        self.listen_host = self.uaclient.listen_host
        self.listen_port = self.uaclient.listen_port
        try:
            rhe = await asyncio.wait_for(hello_fut, timeout=self.reverse_hello_timeout)
        except Exception:
            await self.uaclient.stop_listen()
            self.disconnect_socket()
            raise
        self.last_reverse_hello = rhe
        logger.info(
            "ReverseHello 수신: server_uri=%s endpoint=%s",
            rhe.server_uri,
            rhe.endpoint_url,
        )
        # Hello EndpointUrl 은 ReverseHello 가 준 값을 우선 사용
        if rhe.endpoint_url:
            self._server_url = urlparse(rhe.endpoint_url)
        try:
            await self.send_hello()
            await self.open_secure_channel()
            await self.create_session()
            await self.activate_session(
                username=self._username,
                password=self._password,
                certificate=self.user_certificate,
            )
            self.nodes = Shortcuts(self.uaclient.session)
        except Exception:
            await self.disconnect()
            raise
        return rhe

    async def disconnect(self) -> None:
        try:
            await super().disconnect()
        finally:
            if isinstance(self.uaclient, _ReverseUaClient):
                await self.uaclient.stop_listen()

    async def __aenter__(self) -> ReverseListenClient:
        await self.start()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.disconnect()
