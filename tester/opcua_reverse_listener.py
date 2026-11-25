"""
OPC UA Reverse Connect 로컬 검증 listener.

중앙 AAS reverse listen 이 아직 없을 때, 현장 서버가 이 프로세스로 dial-out 하는지 확인한다.

사용 (프로젝트 루트에서, 터미널 2개):

  # 1) listener (중앙 역할)
  python tester/opcua_reverse_listener.py --listen-port 4841

  # 2) forwarder (.env)
  #   NORTHBOUND_MODE=opcua
  #   OPCUA_REVERSE_CONNECT_ENABLED=true
  #   OPCUA_REVERSE_CONNECT_URL=opc.tcp://127.0.0.1:4841
  python main.py

성공 시 ReverseHello 후 Session 을 열고 Objects 아래 노드 1개를 browse/read 한다.
방화벽: 현장 → 중앙 PORT outbound 만 열면 된다 (이 스크립트는 로컬 listen).
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from asyncua import ua

from opcua_server.reverse_client import ReverseListenClient

NAMESPACE_URI = "urn:middleware:edge:forwarder:tags"


async def _read_sample(client: ReverseListenClient, namespace: str) -> None:
    try:
        ns = await client.get_namespace_index(namespace)
    except Exception:
        ns = 0
        print(f"namespace {namespace!r} 없음 — Objects 만 browse")
    objects = client.nodes.objects
    children = await objects.get_children()
    print(f"Objects children={len(children)}")
    for child in children[:20]:
        name = (await child.read_browse_name()).Name
        node_class = await child.read_node_class()
        if node_class == ua.NodeClass.Variable:
            dv = await child.read_data_value(raise_on_bad_status=False)
            print(f"  {name} = {dv.Value.Value!r} [{dv.StatusCode.name}]")
            return
        print(f"  {name}/")
        if child.nodeid.NamespaceIndex == ns or ns == 0:
            for grand in await child.get_children():
                gname = (await grand.read_browse_name()).Name
                gclass = await grand.read_node_class()
                if gclass == ua.NodeClass.Variable:
                    dv = await grand.read_data_value(raise_on_bad_status=False)
                    print(f"    {gname} = {dv.Value.Value!r} [{dv.StatusCode.name}]")
                    return
                print(f"    {gname}/")
                return
    print("readable variable 를 찾지 못했습니다 (서버 주소 공간 확인)")


async def main() -> None:
    parser = argparse.ArgumentParser(description="OPC UA reverse-connect listener (local central)")
    parser.add_argument("--listen-host", default="0.0.0.0")
    parser.add_argument("--listen-port", type=int, default=4841)
    parser.add_argument(
        "--server-url",
        default="opc.tcp://127.0.0.1:4840/edge/",
        help="Hello 에 쓸 fallback URL (ReverseHello EndpointUrl 이 있으면 그쪽 우선)",
    )
    parser.add_argument("--namespace", default=NAMESPACE_URI)
    parser.add_argument("--timeout", type=float, default=60.0, help="ReverseHello 대기 초")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    client = ReverseListenClient(
        args.server_url,
        listen_host=args.listen_host,
        listen_port=args.listen_port,
        reverse_hello_timeout=args.timeout,
        timeout=max(10.0, args.timeout),
    )
    print(f"listening for reverse connect on opc.tcp://{args.listen_host}:{args.listen_port}")
    rhe = await client.start()
    print(f"session ok  server_uri={rhe.server_uri!r} endpoint={rhe.endpoint_url!r}")
    try:
        await _read_sample(client, args.namespace)
    finally:
        await client.disconnect()
    print("ok")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    except Exception as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(1)
