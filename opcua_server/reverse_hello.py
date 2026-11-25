"""OPC UA TCP ReverseHello (Part 6 §7.1.2.6) 바이너리 인코딩/디코딩."""

from __future__ import annotations

import struct
from dataclasses import dataclass
from urllib.parse import urlparse, urlunparse

from asyncua.ua.ua_binary import Primitives

REVERSE_HELLO_TYPE = b"RHE"
CHUNK_FINAL = b"F"


@dataclass(frozen=True)
class ReverseHello:
    server_uri: str
    endpoint_url: str


def reverse_hello_to_binary(msg: ReverseHello) -> bytes:
    body = Primitives.String.pack(msg.server_uri) + Primitives.String.pack(msg.endpoint_url)
    return REVERSE_HELLO_TYPE + CHUNK_FINAL + struct.pack("<I", 8 + len(body)) + body


def reverse_hello_from_binary(data: bytes) -> ReverseHello:
    if len(data) < 8:
        raise ValueError("ReverseHello 가 너무 짧습니다")
    if data[:3] != REVERSE_HELLO_TYPE or data[3:4] != CHUNK_FINAL:
        raise ValueError(f"ReverseHello 헤더가 아닙니다: {data[:4]!r}")
    size = struct.unpack_from("<I", data, 4)[0]
    if len(data) < size:
        raise ValueError(f"ReverseHello 불완전: need={size} got={len(data)}")
    body = memoryview(data)[8:size]
    from asyncua.common.utils import Buffer

    buf = Buffer(bytes(body))
    server_uri = Primitives.String.unpack(buf)
    endpoint_url = Primitives.String.unpack(buf)
    return ReverseHello(server_uri=server_uri or "", endpoint_url=endpoint_url or "")


def parse_opc_tcp_url(url: str) -> tuple[str, int]:
    parsed = urlparse(url.strip())
    if parsed.scheme != "opc.tcp":
        raise ValueError(f"opc.tcp URL 이 필요합니다: {url!r}")
    host = parsed.hostname
    if not host:
        raise ValueError(f"호스트가 없습니다: {url!r}")
    port = parsed.port or 4840
    return host, port


def advertise_endpoint_url(endpoint: str) -> str:
    """ReverseHello EndpointUrl 용. 0.0.0.0 바인드는 클라이언트가 쓸 수 있게 127.0.0.1 로 바꾼다."""
    parsed = urlparse(endpoint.strip())
    host = parsed.hostname or "127.0.0.1"
    if host in ("0.0.0.0", "::", "[::]"):
        host = "127.0.0.1"
    port = parsed.port
    netloc = f"{host}:{port}" if port else host
    return urlunparse((parsed.scheme or "opc.tcp", netloc, parsed.path or "/", "", "", ""))
