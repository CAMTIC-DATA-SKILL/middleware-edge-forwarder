"""command map 의 행 하나에 값을 publish 하고 응답 토픽에서 결과를 기다린다.

미들웨어에서 COMMAND_ENABLE=true 로 띄운 뒤 사용 (프로젝트 루트):
    python tester/mqtt_cmd.py test-d2200 1
    python tester/mqtt_cmd.py test-d2200 0 --host 192.168.1.10 --wait 8
    python tester/mqtt_cmd.py --topic edge/test/cmd/d2200 --resp-topic edge/test/resp 1   (표 없이 직접 지정)

토픽·응답 토픽은 COMMAND_MAP_FILE 에서 읽는다. MQTT 접속은 익명이다.
종료 코드: 0 ok, 1 ok 아님, 2 응답 없음
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
from pathlib import Path
from uuid import uuid4

import paho.mqtt.client as mqtt
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")


def _load_row(entry_id: str) -> dict:
    path = Path(os.getenv("COMMAND_MAP_FILE", "command_map.json"))
    if not path.is_absolute():
        path = ROOT / path
    data = json.loads(path.read_text(encoding="utf-8"))
    for row in data.get("commands", []):
        if row.get("id") == entry_id:
            return {"topic": row["topic"], "resp_topic": row.get("resp_topic") or data.get("resp_topic", "")}
    raise SystemExit(f"{path} 에 id={entry_id!r} 행이 없습니다")


def main() -> int:
    p = argparse.ArgumentParser(description="MQTT 명령(1워드 쓰기) 테스트")
    p.add_argument("entry_id", nargs="?", help="command map 행 id (--topic 을 쓰면 생략)")
    p.add_argument("value", type=int)
    p.add_argument("--topic", default=None)
    p.add_argument("--resp-topic", default=None)
    p.add_argument("--host", default=os.getenv("MQTT_BROKER_HOST", "127.0.0.1"))
    p.add_argument("--port", type=int, default=int(os.getenv("MQTT_BROKER_PORT", "1883")))
    p.add_argument("--request-id", default=None)
    p.add_argument("--wait", type=float, default=8.0, help="응답 대기 초")
    args = p.parse_args()

    topic, resp_topic = args.topic, args.resp_topic
    if not topic or not resp_topic:
        if not args.entry_id:
            p.error("entry_id 또는 --topic/--resp-topic 이 필요합니다")
        row = _load_row(args.entry_id)
        topic = topic or row["topic"]
        resp_topic = resp_topic or row["resp_topic"]

    request_id = args.request_id or str(uuid4())
    cmd = {"request_id": request_id, "value": args.value}

    done = threading.Event()
    subscribed = threading.Event()
    result: dict = {}

    def on_connect(client, userdata, flags, rc, props):
        client.subscribe(resp_topic, qos=1)

    def on_subscribe(client, userdata, mid, rcs, props):
        subscribed.set()

    def on_message(client, userdata, msg):
        try:
            body = json.loads(msg.payload)
        except json.JSONDecodeError:
            return
        if body.get("request_id") != request_id:
            return
        result.update(body)
        done.set()

    # 익명 접속: client_id·계정 없음
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="",
        protocol=mqtt.MQTTv311,
        clean_session=True,
    )
    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_message = on_message
    client.connect(args.host, args.port)
    client.loop_start()
    try:
        if not subscribed.wait(5):
            print("응답 토픽 구독 실패", file=sys.stderr)
            return 2
        print(f"publish {topic}: {json.dumps(cmd, ensure_ascii=False)}")
        client.publish(topic, json.dumps(cmd), qos=1).wait_for_publish(5)
        if not done.wait(args.wait):
            print(f"(응답 없음 {args.wait}s) resp={resp_topic}")
            return 2
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result.get("status") == "ok" else 1
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    sys.exit(main())
