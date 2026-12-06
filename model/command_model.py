"""command map 스키마: 남향 MQTT 토픽 → collector 쓰기 대상 (PLC 1워드).

명령 토픽·응답 토픽·쓸 번지는 코드가 아니라 이 표(command_map.json)에서만 정한다.
외부는 토픽으로 대상을 고르고 payload 에는 값만 싣는다 (번지를 payload 로 고를 수 없다).
"""

from __future__ import annotations

import re

from pydantic import BaseModel, Field, field_validator, model_validator

from client.errors import ClientError
from mqtt_publisher.topics import require_topic

# 단일 워드 번지만. 비트(D100.5)·구간(D100~101) 불가
_WORD_ADDR = re.compile(r"^[A-Za-z]+\d+$")


def _no_dot(v: str) -> str:
    # collector 토픽 collector.{kind}.{device_key}.{msg_type} 세그먼트
    if not v or "." in v:
        raise ValueError(f"'.' 없는 비어 있지 않은 값이어야 합니다: {v!r}")
    return v


def _topic(v: str) -> str:
    try:
        return require_topic(v.strip())
    except ClientError as e:
        raise ValueError(e.detail or str(e)) from e


class CommandEntry(BaseModel):
    """표의 한 행. 이 토픽에 값이 오면 kind/device_key 의 addr 에 쓴다."""

    id: str
    # 구독할 남향 토픽. 와일드카드 불가 (정확히 일치)
    topic: str
    # 결과를 돌려줄 토픽. 비우면 파일 최상위 resp_topic
    resp_topic: str = ""
    kind: str = "plc"
    device_key: str
    addr: str
    # 값 허용 범위 (선택). collector write_allow 와 별개로 미들웨어에서도 막는다
    min: int | None = None
    max: int | None = None
    # 생략하면 COMMAND_TIMEOUT_MS
    timeout_ms: int | None = Field(default=None, ge=1)
    enabled: bool = True

    _kind = field_validator("kind")(_no_dot)
    _device_key = field_validator("device_key")(_no_dot)

    @field_validator("id")
    @classmethod
    def _id(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("id 가 비어 있습니다")
        return v.strip()

    @field_validator("topic")
    @classmethod
    def _topic_ok(cls, v: str) -> str:
        return _topic(v)

    @field_validator("resp_topic")
    @classmethod
    def _resp_ok(cls, v: str) -> str:
        return _topic(v) if v.strip() else ""

    @field_validator("addr")
    @classmethod
    def _addr(cls, v: str) -> str:
        v = v.strip()
        if not _WORD_ADDR.match(v):
            raise ValueError(f"단일 워드 번지만 허용 (예: D2200): {v!r}")
        return v

    @model_validator(mode="after")
    def _range(self) -> "CommandEntry":
        if self.min is not None and self.max is not None and self.min > self.max:
            raise ValueError(f"min > max: {self.id}")
        return self


class CommandMapFile(BaseModel):
    """command_map.json 루트."""

    # 행에 resp_topic 이 없을 때 쓰는 기본 응답 토픽
    resp_topic: str = ""
    commands: list[CommandEntry] = Field(default_factory=list)

    @field_validator("resp_topic")
    @classmethod
    def _resp_ok(cls, v: str) -> str:
        return _topic(v) if v.strip() else ""

    @model_validator(mode="after")
    def _check(self) -> "CommandMapFile":
        ids: set[str] = set()
        topics: set[str] = set()
        for e in self.commands:
            if not e.resp_topic:
                e.resp_topic = self.resp_topic
            if not e.resp_topic:
                raise ValueError(f"resp_topic 이 없습니다 (행 또는 파일 최상위): {e.id}")
            if e.id in ids:
                raise ValueError(f"id 중복: {e.id}")
            if e.topic in topics:
                raise ValueError(f"topic 중복: {e.topic}")
            ids.add(e.id)
            topics.add(e.topic)
        # 응답 토픽이 명령 토픽이면 자기 응답을 다시 명령으로 받는다
        for e in self.commands:
            if e.resp_topic in topics:
                raise ValueError(f"resp_topic 이 명령 topic 과 같습니다: {e.resp_topic}")
        return self
