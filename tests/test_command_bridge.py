from __future__ import annotations

import asyncio
import json
import unittest
from uuid import uuid4

from command_bridge.bridge import CommandBridge
from model.app_model import AppSettings, CommandSettings, Settings
from model.command_model import CommandEntry, CommandMapFile
from model.ipc_model import IpcMessage
from model.protocol_model import MsgTypeEnum, ProtocolHeaderDTO


class _FakePub:
    def __init__(self) -> None:
        self.sent: list[tuple[str, ProtocolHeaderDTO]] = []

    async def send(self, header: ProtocolHeaderDTO, *, topic: str) -> None:
        self.sent.append((topic, header))


class _FakeMqtt:
    def __init__(self) -> None:
        self.published: list[dict] = []

    def publish(self, topic: str, payload: bytes, qos: int = 0, retain: bool = False) -> None:
        self.published.append({"topic": topic, "body": json.loads(payload), "retain": retain})


TOPIC = "edge/test/cmd/d2200"
RESP = "edge/test/resp"


def _entries() -> list[CommandEntry]:
    return CommandMapFile.model_validate(
        {
            "resp_topic": RESP,
            "commands": [
                {"id": "d2200", "topic": TOPIC, "device_key": "plc-1", "addr": "D2200", "min": 0, "max": 1},
                {"id": "d2201", "topic": "edge/test/cmd/d2201", "resp_topic": "edge/test/resp/2", "device_key": "plc-1", "addr": "D2201"},
                {"id": "off", "topic": "edge/test/cmd/off", "device_key": "plc-1", "addr": "D2202", "enabled": False},
            ],
        }
    ).commands


def _bridge(**cmd) -> tuple[CommandBridge, _FakePub, _FakeMqtt]:
    pub = _FakePub()
    settings = Settings(
        app=AppSettings(command=CommandSettings(enable=True, **cmd)),
        commands=_entries(),
    )
    bridge = CommandBridge(settings, pub=pub)  # type: ignore[arg-type]
    mqtt = _FakeMqtt()
    bridge._client = mqtt  # type: ignore[assignment]
    bridge._loop = asyncio.get_running_loop()
    return bridge, pub, mqtt


def _cmd(**over: object) -> bytes:
    body = {"request_id": "r1", "value": 1}
    body.update(over)
    return json.dumps(body).encode()


def _ack(bridge: CommandBridge, pub: _FakePub, *, device_key: str = "plc-1", status: str = "ok", code: str = "S-0000") -> IpcMessage:
    sent = pub.sent[-1][1]
    header = ProtocolHeaderDTO(
        msg_id=uuid4(),
        gateway_address="middleware",
        collector_address=device_key,
        msg_type=MsgTypeEnum.ACK,
        msg_body={
            "ref_msg_id": str(sent.msg_id),
            "device_key": device_key,
            "action": "CONTROL_COMMAND",
            "status": status,
            "code": code,
            "results": [{"addr": "D2200", "value": 1, "error": None if status == "ok" else code}],
        },
        timestamp_ms=0,
    )
    return IpcMessage(kind="plc", header=header, topic=f"collector.plc.{device_key}.ack", address=device_key)


class CommandBridgeTest(unittest.IsolatedAsyncioTestCase):
    async def test_command_becomes_cmd_w_and_ack_becomes_response(self) -> None:
        bridge, pub, mqtt = _bridge()
        await bridge._handle_command(TOPIC, _cmd(), False)

        topic, header = pub.sent[0]
        self.assertEqual(topic, "middleware.gateway.cmd_w")
        self.assertEqual(header.msg_type, MsgTypeEnum.CMD_W)
        self.assertEqual(header.collector_address, "plc-1")
        self.assertEqual(header.msg_body["command"], [{"addr": "D2200", "value": 1, "error": None}])
        self.assertEqual(mqtt.published, [])

        self.assertTrue(bridge.on_ack(_ack(bridge, pub)))
        resp = mqtt.published[0]
        self.assertEqual(resp["topic"], RESP)
        self.assertEqual(resp["body"]["request_id"], "r1")
        self.assertEqual(resp["body"]["status"], "ok")
        self.assertFalse(resp["retain"])

    async def test_rejected_ack_is_forwarded(self) -> None:
        bridge, pub, mqtt = _bridge()
        await bridge._handle_command(TOPIC, _cmd(), False)
        bridge.on_ack(_ack(bridge, pub, status="rejected", code="E-4106"))
        self.assertEqual(mqtt.published[0]["body"]["status"], "rejected")
        self.assertEqual(mqtt.published[0]["body"]["code"], "E-4106")

    async def test_ack_from_other_device_is_ignored(self) -> None:
        bridge, pub, mqtt = _bridge()
        await bridge._handle_command(TOPIC, _cmd(), False)
        self.assertFalse(bridge.on_ack(_ack(bridge, pub, device_key="other")))
        self.assertEqual(mqtt.published, [])

    async def test_duplicate_request_id(self) -> None:
        bridge, pub, mqtt = _bridge()
        await bridge._handle_command(TOPIC, _cmd(), False)
        await bridge._handle_command(TOPIC, _cmd(), False)  # 처리 중 → 무시
        self.assertEqual(len(pub.sent), 1)
        bridge.on_ack(_ack(bridge, pub))
        await bridge._handle_command(TOPIC, _cmd(), False)  # 완료 후 → 이전 응답 재발행
        self.assertEqual(len(pub.sent), 1)
        self.assertEqual(len(mqtt.published), 2)

    async def test_invalid_commands_are_rejected_without_sending(self) -> None:
        bridge, pub, mqtt = _bridge()
        bad_payloads = (
            _cmd(value="1"),
            _cmd(value=True),
            _cmd(value=2),  # max=1
            _cmd(value=-1),  # min=0
            _cmd(addr="D9999"),  # payload 로 번지를 바꾸려는 시도
            _cmd(device_key="plc-2"),
            _cmd(timeout_ms=0),
            b"not json",
            b"[1]",
        )
        for bad in bad_payloads:
            await bridge._handle_command(TOPIC, bad, False)
        self.assertEqual(pub.sent, [])
        self.assertEqual(len(mqtt.published), len(bad_payloads))
        self.assertTrue(all(m["body"]["status"] == "rejected" for m in mqtt.published))

    async def test_bare_integer_payload(self) -> None:
        bridge, pub, _ = _bridge()
        await bridge._handle_command(TOPIC, b"1", False)
        self.assertEqual(pub.sent[0][1].msg_body["command"][0]["value"], 1)

    async def test_topic_selects_target_and_response_topic(self) -> None:
        bridge, pub, mqtt = _bridge()
        await bridge._handle_command("edge/test/cmd/d2201", b"7", False)
        self.assertEqual(pub.sent[0][1].msg_body["command"][0]["addr"], "D2201")
        bridge.on_ack(_ack(bridge, pub))
        self.assertEqual(mqtt.published[0]["topic"], "edge/test/resp/2")
        self.assertEqual(mqtt.published[0]["body"]["id"], "d2201")

    async def test_unknown_or_disabled_topic_is_ignored(self) -> None:
        bridge, pub, mqtt = _bridge()
        await bridge._handle_command("edge/test/cmd/off", b"1", False)
        await bridge._handle_command("edge/other", b"1", False)
        self.assertEqual(pub.sent, [])
        self.assertEqual(mqtt.published, [])
        self.assertNotIn("edge/test/cmd/off", bridge._by_topic)

    async def test_same_request_id_on_different_rows_is_not_duplicate(self) -> None:
        bridge, pub, _ = _bridge()
        await bridge._handle_command(TOPIC, _cmd(), False)
        await bridge._handle_command("edge/test/cmd/d2201", _cmd(), False)
        self.assertEqual(len(pub.sent), 2)

    async def test_retained_command_is_ignored(self) -> None:
        bridge, pub, mqtt = _bridge()
        await bridge._handle_command(TOPIC, _cmd(), True)
        self.assertEqual(pub.sent, [])
        self.assertEqual(mqtt.published, [])

    async def test_timeout_response(self) -> None:
        bridge, pub, mqtt = _bridge(ack_wait_s=0.05)
        await bridge._handle_command(TOPIC, _cmd(), False)
        await asyncio.sleep(0.15)
        self.assertEqual(mqtt.published[0]["body"]["status"], "timeout")
        # 늦게 온 ACK 는 무시
        self.assertFalse(bridge.on_ack(_ack(bridge, pub)))


class CommandMapTest(unittest.TestCase):
    def _load(self, **over: object) -> CommandMapFile:
        data: dict = {
            "resp_topic": RESP,
            "commands": [{"id": "a", "topic": "t/a", "device_key": "plc-1", "addr": "D1"}],
        }
        data.update(over)
        return CommandMapFile.model_validate(data)

    def test_resp_topic_falls_back_to_file_level(self) -> None:
        self.assertEqual(self._load().commands[0].resp_topic, RESP)

    def test_rejects_bad_maps(self) -> None:
        from pydantic import ValidationError

        row = {"id": "a", "topic": "t/a", "device_key": "plc-1", "addr": "D1"}
        bad = [
            {"commands": [dict(row, topic="t/#")]},  # 와일드카드
            {"commands": [dict(row, addr="D1.5")]},  # 비트
            {"commands": [dict(row, addr="D1~D3")]},  # 구간
            {"commands": [dict(row, device_key="a.b")]},
            {"commands": [row, dict(row, id="b")]},  # topic 중복
            {"commands": [row, dict(row, topic="t/b")]},  # id 중복
            {"commands": [dict(row, min=2, max=1)]},
            {"resp_topic": "", "commands": [row]},  # 응답 토픽 없음
            {"commands": [dict(row, resp_topic="t/a")]},  # 응답 = 명령 토픽
        ]
        for extra in bad:
            with self.assertRaises(ValidationError, msg=str(extra)):
                self._load(**extra)

    def test_example_file_is_valid(self) -> None:
        from pathlib import Path

        data = json.loads((Path(__file__).resolve().parents[1] / "command_map.example.json").read_text(encoding="utf-8"))
        self.assertTrue(CommandMapFile.model_validate(data).commands)


if __name__ == "__main__":
    unittest.main()
