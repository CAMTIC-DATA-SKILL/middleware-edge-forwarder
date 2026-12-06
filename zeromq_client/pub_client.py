"""collector 로 cmd_w 를 보내는 PUB 클라이언트 (asyncio)."""

from __future__ import annotations

import logging

import zmq
import zmq.asyncio

from client.errors import ClientError, to_client_error
from model.error_model import ClientErrorCode
from model.protocol_model import ProtocolHeaderDTO
from zeromq_client.base_client import BaseZmqClient

logger = logging.getLogger(__name__)


class ZmqPubClient(BaseZmqClient):
    """[topic, json] multipart PUB. 논블로킹 송신 (가득 차면 TIMEOUT)."""

    socket_type = zmq.PUB

    async def send(self, header: ProtocolHeaderDTO, *, topic: str) -> None:
        payload = header.model_dump_json().encode("utf-8")
        try:
            await self.sock.send_multipart([topic.encode("utf-8"), payload], flags=zmq.NOBLOCK)
        except zmq.Again as e:
            raise ClientError(ClientErrorCode.TIMEOUT, f"PUB 송신 버퍼 가득: {self._target()}") from e
        except ClientError:
            raise
        except Exception as e:
            raise to_client_error(e, default=ClientErrorCode.WRITE_FAILED) from e
        logger.debug("zmq pub [%s] %s", topic, header.msg_type.value)
