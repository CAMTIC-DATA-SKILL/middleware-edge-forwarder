"""
현장 OPC UA Server → 중앙 Client reverse dial-out.

asyncua 2.x 는 공식 Reverse Connect 가 없어 BinaryServer 와 같은 OPCUAProtocol 을
create_connection 으로 붙인 뒤 ReverseHello 를 보낸다. normal listen 과 병행한다.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Any
from urllib.parse import urlparse

from asyncua import Server
from asyncua.server.binary_server_asyncio import OPCUAProtocol

from opcua_server.reverse_hello import (
    ReverseHello,
    advertise_endpoint_url,
    parse_opc_tcp_url,
    reverse_hello_to_binary,
)

logger = logging.getLogger(__name__)


class _ReverseOPCUAProtocol(OPCUAProtocol):
    """연결 종료를 supervisor 에 알린다."""

    def __init__(self, *args: Any, on_lost: Callable[[], None], **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._on_lost = on_lost
        self._lost_notified = False

    def connection_lost(self, ex: BaseException | None) -> None:
        try:
            super().connection_lost(ex)
        finally:
            if not self._lost_notified:
                self._lost_notified = True
                self._on_lost()


class ReverseConnectSupervisor:
    """
    enabled 이면 중앙 URL 로 TCP 를 열고 ReverseHello 를 보낸 뒤,
    끊기면 retry_interval_s 간격으로 재시도한다.
    max_retry <= 0 이면 무한 재시도.
    """

    def __init__(
        self,
        server: Server,
        url: str,
        *,
        server_uri: str,
        endpoint_url: str | None = None,
        retry_interval_s: float = 5.0,
        max_retry: int = 0,
        connect_timeout_s: float = 10.0,
    ) -> None:
        self._server = server
        self._url = url.strip()
        self._server_uri = server_uri
        self._endpoint_url = endpoint_url.strip() if endpoint_url else ""
        self._retry_interval_s = max(0.5, float(retry_interval_s))
        self._max_retry = int(max_retry)
        self._connect_timeout_s = max(1.0, float(connect_timeout_s))
        self._task: asyncio.Task[None] | None = None
        self._stopping = False
        self._transport: asyncio.Transport | None = None
        self._lost = asyncio.Event()

    @property
    def url(self) -> str:
        return self._url

    def start(self) -> None:
        if self._task is not None:
            return
        self._stopping = False
        self._task = asyncio.create_task(self._run(), name="opcua-reverse-connect")

    async def stop(self) -> None:
        self._stopping = True
        self._lost.set()
        if self._transport is not None and not self._transport.is_closing():
            self._transport.close()
        task = self._task
        self._task = None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def _run(self) -> None:
        host, port = parse_opc_tcp_url(self._url)
        endpoint_url = self._endpoint_url or advertise_endpoint_url(self._server.endpoint.geturl())
        attempts = 0
        logger.info(
            "OPC UA reverse connect 시작: %s (retry=%ss, max_retry=%s)",
            self._url,
            self._retry_interval_s,
            "∞" if self._max_retry <= 0 else self._max_retry,
        )
        while not self._stopping:
            attempts += 1
            try:
                await self._connect_once(host, port, endpoint_url)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("OPC UA reverse connect 실패 (%s): %s", self._url, exc)
            if self._stopping:
                break
            if self._max_retry > 0 and attempts >= self._max_retry:
                logger.error(
                    "OPC UA reverse connect 최대 재시도 초과 (%s회): %s",
                    self._max_retry,
                    self._url,
                )
                break
            await asyncio.sleep(self._retry_interval_s)

    async def _connect_once(self, host: str, port: int, endpoint_url: str) -> None:
        bserver = self._server.bserver
        if bserver is None:
            raise RuntimeError("BinaryServer 가 아직 시작되지 않았습니다")

        self._lost = asyncio.Event()

        def on_lost() -> None:
            self._lost.set()

        def factory() -> _ReverseOPCUAProtocol:
            return _ReverseOPCUAProtocol(
                iserver=self._server.iserver,
                policies=self._server._policies,
                clients=bserver.clients,
                closing_tasks=bserver.closing_tasks,
                limits=self._server.limits,
                on_lost=on_lost,
            )

        logger.info("OPC UA reverse connect 시도: %s:%s", host, port)
        transport, _protocol = await asyncio.wait_for(
            asyncio.get_running_loop().create_connection(factory, host, port),
            timeout=self._connect_timeout_s,
        )
        self._transport = transport
        rhe = ReverseHello(server_uri=self._server_uri, endpoint_url=endpoint_url)
        transport.write(reverse_hello_to_binary(rhe))
        logger.info(
            "OPC UA ReverseHello 전송: peer=%s server_uri=%s endpoint=%s",
            transport.get_extra_info("peername"),
            self._server_uri,
            endpoint_url,
        )
        await self._lost.wait()
        logger.info("OPC UA reverse connect 끊김: %s", self._url)
        self._transport = None


def reverse_url_host_port(url: str) -> tuple[str, int]:
    """테스트/문서용. urlparse 기반."""
    return parse_opc_tcp_url(url)


def is_reverse_url(url: str) -> bool:
    try:
        parsed = urlparse(url.strip())
    except Exception:
        return False
    return parsed.scheme == "opc.tcp" and bool(parsed.hostname)
