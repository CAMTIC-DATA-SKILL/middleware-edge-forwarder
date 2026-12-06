"""외부 MQTT 명령 → collector cmd_w 변환 브리지.

남향 토픽은 코드에 박지 않고 command map(`command_map.json`)에서 읽는다.
표의 토픽마다 구독하고, 그 토픽에 값이 오면 표가 정한 kind/device_key/addr 에 쓰는 cmd_w 를
ZeroMQ PUB 으로 collector 에 보낸다. collector 의 ACK 는 forwarder 의 SUB 로 들어와 on_ack() 로
넘어오고, 표가 정한 응답 토픽에 발행한다.
PLC 쓰기 허용 번지 판단은 collector(`write_allow`)가 한다. 여기서는 형식과 표의 min/max 만 본다.

MQTT 접속은 익명이다 (client_id·계정 없음, 브로커가 ID 를 부여). 브로커 주소·TLS 만 MQTT_* 를 쓴다.

명령 payload (표의 topic 으로 publish):
    {"request_id": "abc-1", "value": 1}   또는 정수만  1
    번지·device_key 는 payload 로 못 정한다 (넣으면 거부)
응답 payload (표의 resp_topic):
    {"request_id": "abc-1", "status": "ok|rejected|error|timeout", "code": "S-0000", "reason": null, "results": [...]}
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

import paho.mqtt.client as mqtt
from pydantic import ValidationError

from client.errors import ClientError
from model.app_model import Settings
from model.command_model import CommandEntry
from model.error_model import ClientErrorCode
from model.ipc_model import IpcMessage
from model.protocol_model import (
    MsgAckDTO,
    MsgCmdWDTO,
    MsgCmdWEnum,
    MsgTypeEnum,
    MsgWriteItemDTO,
    ProtocolHeaderDTO,
)
from zeromq_client.pub_client import ZmqPubClient
from zeromq_client.topics import CMD_W_TOPIC

logger = logging.getLogger(__name__)

GATEWAY_ADDRESS = "middleware"
MAX_PAYLOAD_BYTES = 4096
# 같은 request_id 재수신 시 이전 응답을 다시 보내기 위해 기억할 개수
RECENT_MAX = 128


@dataclass
class _Pending:
    entry: CommandEntry
    request_id: str
    created: float = field(default_factory=time.monotonic)
    timer: asyncio.TimerHandle | None = None


class CommandBridge:
    def __init__(self, settings: Settings, *, pub: ZmqPubClient | None = None) -> None:
        app = settings.app
        self.cfg = app.command
        self._mqtt_cfg = app.mqtt
        self._zmq_kinds = list(app.zmq.collector_kinds)
        # 남향 토픽 표: topic → 행. 와일드카드 없이 정확히 일치
        self._by_topic: dict[str, CommandEntry] = {e.topic: e for e in settings.commands if e.enabled}
        self._pub = pub or ZmqPubClient(
            self.cfg.pub_endpoints,
            bind=self.cfg.pub_bind,
            linger_ms=app.zmq.linger_ms,
        )
        self._client: mqtt.Client | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._inbox: asyncio.Queue[tuple[str, bytes, bool]] = asyncio.Queue(maxsize=256)
        # msg_id(str) → 응답 대기 중인 요청
        self._pending: dict[str, _Pending] = {}
        self._pending_ids: set[str] = set()
        # (행 id, request_id) → 마지막 응답 payload
        self._recent: OrderedDict[str, bytes] = OrderedDict()

    # ── 수명주기 ────────────────────────────────────────────────

    def start(self) -> bool:
        """PUB 을 열고 MQTT 접속을 시작한다. PUB 을 못 열면 False (브리지만 끄고 계속 진행)."""
        self._loop = asyncio.get_running_loop()
        if not self._by_topic:
            logger.error("command map 에 쓸 수 있는 명령이 없습니다 (COMMAND_MAP_FILE 확인) — 브리지를 쓰지 않습니다")
            return False
        for e in self._by_topic.values():
            if self._zmq_kinds and e.kind not in self._zmq_kinds:
                logger.warning(
                    "명령 %s: kind=%s 가 ZMQ_COLLECTOR_KINDS 에 없어 ACK 를 받지 못합니다 (timeout 으로 응답됨)",
                    e.id,
                    e.kind,
                )
        try:
            self._pub.connect()
        except ClientError as e:
            logger.error(
                "명령 브리지 ZeroMQ PUB 열기 실패: %s(%s) %s — 브리지를 쓰지 않습니다",
                e.code.value,
                e.code.label,
                e.detail or e,
            )
            return False
        logger.info("명령 브리지 ZeroMQ PUB ready %s topic=%s", self._pub._target(), CMD_W_TOPIC)

        m = self._mqtt_cfg
        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            # client_id·계정은 쓰지 않는다. 빈 ID 는 clean session 에서만 허용되고 브로커가 ID 를 부여한다
            client_id="",
            protocol=mqtt.MQTTv311,
            # 접속 끊긴 동안의 명령을 나중에 재생하지 않는다
            clean_session=True,
        )
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        client.reconnect_delay_set(min_delay=1, max_delay=30)
        if m.tls:
            client.tls_set()
        self._client = client
        # 브로커가 내려가 있어도 forwarder 는 계속 돈다. paho 가 재접속한다
        client.connect_async(m.host, m.port, keepalive=m.keepalive_s)
        client.loop_start()
        logger.info("명령 브리지 MQTT 접속 시도 %s:%s (익명) 명령 %d개", m.host, m.port, len(self._by_topic))
        for e in self._by_topic.values():
            logger.info(
                "  명령 %s: %s → %s/%s %s (응답 %s)",
                e.id,
                e.topic,
                e.kind,
                e.device_key,
                e.addr,
                e.resp_topic,
            )
        return True

    async def run(self) -> None:
        """MQTT 로 들어온 명령을 순서대로 처리한다."""
        while True:
            topic, payload, retained = await self._inbox.get()
            try:
                await self._handle_command(topic, payload, retained)
            except Exception:
                logger.exception("명령 처리 실패")

    def close(self) -> None:
        for p in self._pending.values():
            if p.timer is not None:
                p.timer.cancel()
        self._pending.clear()
        self._pending_ids.clear()
        client, self._client = self._client, None
        if client is not None:
            try:
                client.disconnect()
            finally:
                client.loop_stop()
        self._pub.close()

    # ── MQTT 콜백 (paho 스레드) ──────────────────────────────────

    def _on_connect(self, client: mqtt.Client, userdata: Any, flags: Any, reason_code: Any, properties: Any) -> None:
        if getattr(reason_code, "is_failure", False):
            logger.error("명령 브리지 MQTT 연결 거부: %s", reason_code)
            return
        # 재접속마다 표의 모든 토픽을 다시 구독한다
        client.subscribe([(t, self.cfg.qos) for t in self._by_topic])
        logger.info("명령 브리지 MQTT 연결됨, 구독 %d개 (qos=%d)", len(self._by_topic), self.cfg.qos)

    def _on_disconnect(self, client: mqtt.Client, userdata: Any, flags: Any, reason_code: Any, properties: Any) -> None:
        logger.warning("명령 브리지 MQTT 연결 끊김: %s", reason_code)

    def _on_message(self, client: mqtt.Client, userdata: Any, message: mqtt.MQTTMessage) -> None:
        loop = self._loop
        if loop is None:
            return
        try:
            loop.call_soon_threadsafe(self._enqueue, message.topic, bytes(message.payload), bool(message.retain))
        except RuntimeError:
            pass  # 루프 종료 중

    def _enqueue(self, topic: str, payload: bytes, retained: bool) -> None:
        try:
            self._inbox.put_nowait((topic, payload, retained))
        except asyncio.QueueFull:
            logger.warning("명령 큐가 가득 차서 버립니다")

    # ── 명령 처리 ───────────────────────────────────────────────

    async def _handle_command(self, topic: str, payload: bytes, retained: bool) -> None:
        entry = self._by_topic.get(topic)
        if entry is None:
            logger.warning("표에 없는 토픽 무시: %s", topic)
            return
        if retained:
            # retain 된 명령은 재접속 때마다 다시 실행될 수 있어 무시한다
            logger.warning("retain 명령 무시: %s", topic)
            return
        if len(payload) > MAX_PAYLOAD_BYTES:
            logger.warning("명령 payload 가 너무 큽니다: %d bytes (%s)", len(payload), topic)
            return
        try:
            req = json.loads(payload)
        except (json.JSONDecodeError, UnicodeDecodeError):
            self._respond(entry, None, "rejected", ClientErrorCode.CMD_BODY_INVALID, "JSON 파싱 실패")
            return
        # 정수만 보내도 된다
        if isinstance(req, int) and not isinstance(req, bool):
            req = {"value": req}
        if not isinstance(req, dict):
            self._respond(entry, None, "rejected", ClientErrorCode.CMD_BODY_INVALID, "JSON 객체 또는 정수가 아님")
            return

        request_id = str(req.get("request_id") or uuid4())
        key = f"{entry.id}\x00{request_id}"

        cached = self._recent.get(key)
        if cached is not None:
            logger.info("명령 중복 %s request_id=%s → 이전 응답 재발행", entry.id, request_id)
            self._publish(entry.resp_topic, cached)
            return
        if key in self._pending_ids:
            logger.info("명령 중복 %s request_id=%s (처리 중) → 무시", entry.id, request_id)
            return

        # 대상은 표가 정한다. payload 로 바꾸려는 시도는 숨기지 않고 거부한다
        forbidden = sorted(k for k in ("device_key", "addr", "kind") if k in req)
        if forbidden:
            return self._reject(entry, request_id, f"{', '.join(forbidden)} 는 command map 이 정함")
        value = req.get("value")
        if isinstance(value, bool) or not isinstance(value, int):
            return self._reject(entry, request_id, "value 는 정수")
        if entry.min is not None and value < entry.min:
            return self._reject(entry, request_id, f"value < min({entry.min})")
        if entry.max is not None and value > entry.max:
            return self._reject(entry, request_id, f"value > max({entry.max})")
        timeout_ms = req.get("timeout_ms", entry.timeout_ms or self.cfg.timeout_ms)
        if isinstance(timeout_ms, bool) or not isinstance(timeout_ms, int) or timeout_ms <= 0:
            return self._reject(entry, request_id, "timeout_ms 는 양의 정수")

        body = MsgCmdWDTO(
            device_key=entry.device_key,
            action=MsgCmdWEnum.CONTROL_COMMAND,
            command=[MsgWriteItemDTO(addr=entry.addr, value=value)],
            timeout_ms=timeout_ms,
        )
        header = ProtocolHeaderDTO(
            msg_id=uuid4(),
            gateway_address=GATEWAY_ADDRESS,
            collector_address=entry.device_key,
            msg_type=MsgTypeEnum.CMD_W,
            msg_body=body.model_dump(mode="json"),
            timestamp_ms=int(time.time() * 1000),
        )
        msg_id = str(header.msg_id)
        pending = _Pending(entry=entry, request_id=request_id)
        assert self._loop is not None
        pending.timer = self._loop.call_later(self.cfg.ack_wait_s, self._on_timeout, msg_id)
        self._pending[msg_id] = pending
        self._pending_ids.add(key)

        try:
            await self._pub.send(header, topic=CMD_W_TOPIC)
        except ClientError as e:
            self._finish(msg_id)
            self._respond(entry, request_id, "error", e.code, e.detail or e.code.label)
            return
        logger.info(
            "cmd_w 전송 %s request_id=%s msg_id=%s %s/%s %s=%s",
            entry.id,
            request_id,
            msg_id,
            entry.kind,
            entry.device_key,
            entry.addr,
            value,
        )

    def _reject(self, entry: CommandEntry, request_id: str, reason: str) -> None:
        self._respond(entry, request_id, "rejected", ClientErrorCode.CMD_BODY_INVALID, reason)

    # ── ACK / 타임아웃 ──────────────────────────────────────────

    def on_ack(self, msg: IpcMessage) -> bool:
        """forwarder 가 받은 ACK 를 넘겨받는다. 이 브리지의 요청에 대한 것이면 True."""
        ref = msg.header.msg_body.get("ref_msg_id") if isinstance(msg.header.msg_body, dict) else None
        pending = self._pending.get(str(ref)) if ref is not None else None
        if pending is None:
            return False
        # 같은 PUB 을 듣는 다른 collector 의 거부 ACK 는 무시한다
        if msg.kind != pending.entry.kind or msg.device_key != pending.entry.device_key:
            logger.debug("다른 수집원의 ACK 무시: %s", msg.topic)
            return False
        try:
            ack = MsgAckDTO.model_validate(msg.header.msg_body)
        except ValidationError as e:
            logger.warning("ACK 파싱 실패 [%s]: %s", msg.topic, e)
            return False
        self._finish(str(ack.ref_msg_id))
        self._respond(
            pending.entry,
            pending.request_id,
            ack.status,
            ack.code,
            ack.reason,
            results=[r.model_dump(mode="json") for r in ack.results] if ack.results else None,
        )
        return True

    def _on_timeout(self, msg_id: str) -> None:
        pending = self._finish(msg_id)
        if pending is None:
            return
        # 쓰기가 실제로 반영됐는지는 알 수 없다. 데이터 스캔 값으로 확인해야 한다
        self._respond(
            pending.entry,
            pending.request_id,
            "timeout",
            ClientErrorCode.TIMEOUT,
            f"collector ACK 없음 ({self.cfg.ack_wait_s:g}s). 반영 여부 불명",
        )

    def _finish(self, msg_id: str) -> _Pending | None:
        pending = self._pending.pop(msg_id, None)
        if pending is None:
            return None
        self._pending_ids.discard(f"{pending.entry.id}\x00{pending.request_id}")
        if pending.timer is not None:
            pending.timer.cancel()
        return pending

    # ── 응답 발행 ───────────────────────────────────────────────

    def _respond(
        self,
        entry: CommandEntry,
        request_id: str | None,
        status: str,
        code: ClientErrorCode | str,
        reason: str | None,
        *,
        results: list[dict] | None = None,
    ) -> None:
        body = {
            "id": entry.id,
            "request_id": request_id,
            "status": status,
            "code": code.value if isinstance(code, ClientErrorCode) else code,
            "reason": reason,
            "ts_ms": int(time.time() * 1000),
        }
        if results is not None:
            body["results"] = results
        payload = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        if request_id is not None:
            self._recent[f"{entry.id}\x00{request_id}"] = payload
            while len(self._recent) > RECENT_MAX:
                self._recent.popitem(last=False)
        self._publish(entry.resp_topic, payload)
        logger.info("명령 응답 %s request_id=%s status=%s code=%s", entry.id, request_id, status, body["code"])

    def _publish(self, resp_topic: str, payload: bytes) -> None:
        client = self._client
        if client is None:
            return
        try:
            client.publish(resp_topic, payload, qos=1, retain=False)
        except Exception as e:
            logger.warning("명령 응답 발행 실패: %s", e)
