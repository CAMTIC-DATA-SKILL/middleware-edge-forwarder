"""collector ↔ 미들웨어 프로토콜 DTO (collector-plc 와이어와 동일).

수신: data / health / ack. 송신: cmd_w (command_bridge 만 사용). cmd_r 은 다루지 않는다.
샘플 type/value 는 collector 종류(plc, robot …)마다 달라 문자열·넓은 유니온으로 받는다.
"""

from __future__ import annotations

from enum import StrEnum
from typing import List, Optional, Union
from uuid import UUID

from pydantic import BaseModel, Field, model_validator


class MsgTypeEnum(StrEnum):
    CMD_R = "cmd_r"
    CMD_W = "cmd_w"
    ACK = "ack"
    HEALTH = "health"
    DATA = "data"


class ProtocolHeaderDTO(BaseModel):
    msg_id: UUID
    gateway_address: str
    collector_address: str
    msg_type: MsgTypeEnum
    msg_body: dict
    timestamp_ms: int


def _alias_device_address(data: object) -> object:
    # 구버전 wire: device_address → device_key
    if isinstance(data, dict) and "device_key" not in data and "device_address" in data:
        data = dict(data)
        data["device_key"] = data.pop("device_address")
    return data


class MsgHealthDTO(BaseModel):
    device_key: str
    ipc_ok: bool
    device_ok: bool
    reason: Optional[str] = None
    observed_ms: int

    @model_validator(mode="before")
    @classmethod
    def _alias(cls, data: object) -> object:
        return _alias_device_address(data)


_SocketValue = Union[bool, int, float, str, list]


class MsgSampleDTO(BaseModel):
    # plc: D100 / D800.0 / D100~101, robot: S0004 등 collector 가 파싱한 주소
    addr: str
    # plc: word|bit|int|long word|ascii, robot: u16|i16|f32 …
    type: Optional[str] = None
    value: Optional[_SocketValue] = None
    error: Optional[str] = None
    # robot collector 처럼 포인트 이름을 싣는 경우
    name: Optional[str] = None


class MsgSocketDTO(BaseModel):
    """HI6 S relay 소켓 한 자리. collector DATA `sockets[]` 와 같다."""

    name: str
    s_block: Optional[int] = None
    command: Optional[int] = None
    command_name: Optional[str] = None
    params: dict[str, Union[int, float, str]] = Field(default_factory=dict)
    value: Optional[dict[str, _SocketValue]] = None
    blocks: Optional[list[int]] = None
    error: Optional[str] = None


class MsgDataDTO(BaseModel):
    device_key: str
    sample_ms: int
    samples: List[MsgSampleDTO]
    sockets: List[MsgSocketDTO] = Field(default_factory=list)

    @model_validator(mode="before")
    @classmethod
    def _alias(cls, data: object) -> object:
        return _alias_device_address(data)


class MsgCmdWEnum(StrEnum):
    CONTROL_COMMAND = "CONTROL_COMMAND"


class MsgWriteItemDTO(BaseModel):
    addr: str
    value: int
    error: Optional[str] = None


class MsgCmdWDTO(BaseModel):
    """미들웨어 → collector 쓰기 요청."""

    device_key: str
    action: MsgCmdWEnum = MsgCmdWEnum.CONTROL_COMMAND
    command: List[MsgWriteItemDTO]
    # collector 가 수신 시각 기준으로 계산하는 허용 소요 시간(ms)
    timeout_ms: int


class MsgAckDTO(BaseModel):
    """collector → 미들웨어 명령 응답. status 는 ok / rejected / error."""

    ref_msg_id: UUID
    device_key: str
    action: str
    status: str
    code: str = "S-0000"
    reason: Optional[str] = None
    applied_ms: Optional[int] = None
    results: Optional[List[MsgWriteItemDTO]] = None
