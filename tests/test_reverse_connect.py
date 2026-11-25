from __future__ import annotations

import asyncio
import socket
import unittest

from asyncua import Client, ua

from model.app_model import OpcUaServerSettings
from opcua_server.reverse_client import ReverseListenClient
from opcua_server.reverse_hello import (
    ReverseHello,
    advertise_endpoint_url,
    reverse_hello_from_binary,
    reverse_hello_to_binary,
)
from opcua_server.server import NorthboundServer, TagNodeSpec

NS_URI = "urn:test:forwarder:tags:reverse"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _cfg(**overrides: object) -> OpcUaServerSettings:
    values: dict[str, object] = {
        "endpoint": f"opc.tcp://127.0.0.1:{_free_port()}/edge/",
        "server_name": "test_forwarder",
        "application_uri": "urn:test:forwarder:reverse",
        "namespace_uri": NS_URI,
        "auto_create_nodes": False,
        "reverse_connect_enabled": False,
    }
    values.update(overrides)
    return OpcUaServerSettings.model_validate(values)


class ReverseHelloCodecTest(unittest.TestCase):
    def test_roundtrip(self) -> None:
        msg = ReverseHello("urn:test:forwarder", "opc.tcp://127.0.0.1:4840/edge/")
        raw = reverse_hello_to_binary(msg)
        self.assertTrue(raw.startswith(b"RHEF"))
        self.assertEqual(reverse_hello_from_binary(raw), msg)

    def test_advertise_rewrites_bind_any(self) -> None:
        self.assertEqual(
            advertise_endpoint_url("opc.tcp://0.0.0.0:4840/edge/"),
            "opc.tcp://127.0.0.1:4840/edge/",
        )


class ReverseConnectOffTest(unittest.IsolatedAsyncioTestCase):
    async def test_normal_dial_in_still_works_when_reverse_off(self) -> None:
        cfg = _cfg()
        server = NorthboundServer(cfg)
        await server.start()
        try:
            self.assertIsNone(server._reverse)
            await server.add_tag(
                TagNodeSpec(
                    tag_id="sample",
                    segments=("Collectors", "robot", "r1"),
                    name="Sample",
                    vtype=ua.VariantType.Int32,
                    source_id="robot/r1",
                )
            )
            await server.update("sample", 42)
            async with Client(url=cfg.endpoint) as client:
                ns = await client.get_namespace_index(NS_URI)
                node = client.get_node(ua.NodeId("sample", ns))
                self.assertEqual(await node.read_value(), 42)
        finally:
            await server.stop()


class ReverseConnectOnTest(unittest.IsolatedAsyncioTestCase):
    async def test_reverse_session_can_read_tag(self) -> None:
        listen_port = _free_port()
        endpoint = f"opc.tcp://127.0.0.1:{_free_port()}/edge/"
        cfg = _cfg(
            endpoint=endpoint,
            reverse_connect_enabled=True,
            reverse_connect_url=f"opc.tcp://127.0.0.1:{listen_port}",
            reverse_connect_retry_interval_s=0.5,
            reverse_connect_timeout_s=5.0,
        )
        server = NorthboundServer(cfg)
        listener = ReverseListenClient(
            endpoint,
            listen_host="127.0.0.1",
            listen_port=listen_port,
            reverse_hello_timeout=15.0,
            timeout=15.0,
        )

        # 중앙이 먼저 listen 한 뒤 현장이 dial-out (운영 순서와 동일)
        hello_fut = await listener.uaclient.start_listen()
        await server.start()
        try:
            await server.add_tag(
                TagNodeSpec(
                    tag_id="rev.sample",
                    segments=("Collectors", "robot", "r1"),
                    name="RevSample",
                    vtype=ua.VariantType.Double,
                    source_id="robot/r1",
                )
            )
            await server.update("rev.sample", 3.14)
            self.assertIsNotNone(server._reverse)

            rhe = await asyncio.wait_for(hello_fut, timeout=15.0)
            listener.last_reverse_hello = rhe
            if rhe.endpoint_url:
                from urllib.parse import urlparse

                listener._server_url = urlparse(rhe.endpoint_url)
            await listener.send_hello()
            await listener.open_secure_channel()
            await listener.create_session()
            await listener.activate_session()

            self.assertEqual(rhe.server_uri, cfg.application_uri)
            ns = await listener.get_namespace_index(NS_URI)
            node = listener.get_node(ua.NodeId("rev.sample", ns))
            self.assertEqual(await node.read_value(), 3.14)
        finally:
            await listener.disconnect()
            await server.stop()

    async def test_reverse_disabled_without_url_does_not_crash(self) -> None:
        cfg = _cfg(reverse_connect_enabled=True, reverse_connect_url="")
        server = NorthboundServer(cfg)
        await server.start()
        try:
            self.assertIsNone(server._reverse)
            await asyncio.sleep(0.05)
        finally:
            await server.stop()


if __name__ == "__main__":
    unittest.main()
