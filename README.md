# middleware_edge_forwarder

엣지에서 collector(`collector-plc`, `collector-*`)가 수집한 데이터를 IPC로 넘겨받아 북향으로 상위 시스템(MES·SCADA 등)에 제공하는 프로세스입니다. 북향은 `NORTHBOUND_MODE`에 따라 **OPC UA 서버** 또는 **MQTT publisher** 중 하나입니다.

IPC 방식은 아직 확정 전이며, 현재는 collector 레포들이 이미 쓰고 있는 **ZeroMQ PUB/SUB** 기준으로 구현되어 있습니다.

## 전체 구조

```mermaid
flowchart LR
    PLC[PLC / 로봇] --> C1[collector-plc]
    PLC --> C2[collector-*]
    C1 -- "ZeroMQ PUB<br>collector.plc.{device_key}.{data|health|ack}" --> F[middleware_edge_forwarder<br>ZeroMQ SUB]
    C2 -- "collector.{kind}.…" --> F
    C1 -- 같은 PUB --> E[embedded_ingest<br>DB·로그·명령]
    F -- "NORTHBOUND_MODE<br>opcua 또는 mqtt" --> U[상위 시스템]
```

- collector는 PUB 소켓을 **bind**, forwarder는 SUB로 **connect** 합니다. ZeroMQ PUB은 여러 SUB에 동시에 전달하므로 `embedded_ingest`와 나란히 붙을 수 있고, collector 쪽 설정은 바꾸지 않아도 됩니다.
- forwarder는 기본적으로 `data`, `health`만 사용합니다. `ack`는 수신 후 버리고 `cmd_r`은 보내지 않습니다. `COMMAND_ENABLE=true` 이면 아래 [외부 MQTT 명령](#외부-mqtt-명령-plc-1워드-쓰기) 용도로만 `cmd_w`를 보내고 `ack`를 받습니다.

## 구성

```
main.py                    # 진입점: logging → forwarder.run
config.py                  # .env + tag map JSON → settings
forwarder.py               # IPC 수신 → 북향 OPC UA 반영 루프 (DATA/HEALTH 처리, 수신 공백 감시)
client/errors.py           # ClientError (collector 레포와 동일)
model/
  app_model.py             # AppSettings / ZmqSettings / OpcUaServerSettings / MqttPublisherSettings
  error_model.py           # ClientErrorCode (collector 와이어 코드 체계)
  protocol_model.py        # ProtocolHeaderDTO, MsgDataDTO, MsgHealthDTO (수신 전용)
  ipc_model.py             # IpcMessage: 전송 방식과 무관한 수신 단위
  tag_model.py             # tag map 스키마
  command_model.py         # command map 스키마 (남향 MQTT 토픽 → 쓸 번지)
zeromq_client/
  base_client.py           # asyncio 소켓 수명주기
  sub_client.py            # [topic, json] multipart → IpcMessage
  topics.py                # 토픽 조립·해석
  pub_client.py            # cmd_w 송신용 PUB (command_bridge 전용)
command_bridge/
  bridge.py                # COMMAND_ENABLE=true: command map 토픽 구독 → cmd_w, ack → 응답 토픽
opcua_server/
  server.py                # NorthboundServer: 노드 생성, 값·품질 갱신, _Forwarder 상태 노드
  values.py                # 형식 변환, 샘플 type → OPC UA 형식, 에러 코드 → StatusCode
  reverse_hello.py         # ReverseHello 바이너리 코덱
  reverse_connect.py       # 현장 → 중앙 Reverse Connect dial-out + 재시도
  reverse_client.py        # 로컬/중앙 검증용 reverse listen Client
mqtt_publisher/
  publisher.py             # MqttPublisher: 브로커 connect / publish / close (기본 구성)
  topics.py                # {root}/{kind}/{device_key}/{name} 조립
tester/
  fake_collector.py        # collector-plc 와 같은 와이어로 DATA/HEALTH PUB
  mqtt_cmd.py              # command map 행에 값을 publish 하고 응답을 기다림
  opcua_reader.py          # 북향 주소 공간 값·품질 출력
  opcua_reverse_listener.py # Reverse Connect 로컬 검증 listener
admin/
  server.py                # 같은 프로세스의 관리 페이지 (상태, .env 저장, 재시작)
  page.html                # 화면
utils/
  logging_setup.py         # 콘솔 로깅
  message_log.py           # IPC 수신 메시지 요약(콘솔) + 전문(일별 파일)
tag_map.example.json       # tag map 예시 (tag_map.json 으로 복사)
command_map.example.json   # command map 예시 (command_map.json 으로 복사)
systemd/, service_add.sh   # 서비스 등록
```

IPC가 바뀌면 `IpcMessage`를 돌려주는 클라이언트(`recv()`)만 새로 만들면 되고, `forwarder.py`의 DATA/HEALTH 처리와 OPC UA 쪽은 그대로 씁니다.

## 환경 준비

Python 3.11 이상 (collector-plc와 동일).

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
cp tag_map.example.json tag_map.json   # 선택. 없으면 auto 노드만 사용
```

## 실행

```bash
python main.py
```

### 엔드포인트 맞추기

| 역할 | collector-plc (.env) | middleware_edge_forwarder (.env) |
| --- | --- | --- |
| DATA/HEALTH 전달 | `ZMQ_PUB_ENDPOINT=tcp://127.0.0.1:5556` + `ZMQ_PUB_BIND=true` | `ZMQ_SUB_ENDPOINTS=tcp://127.0.0.1:5556` + `ZMQ_SUB_BIND=false` |

collector가 여러 개(포트가 다름)라면 `ZMQ_SUB_ENDPOINTS`에 쉼표로 모두 적습니다. SUB 소켓 하나가 전부에 connect 합니다.

#### 수집기 종류 구독: `ZMQ_COLLECTOR_KINDS`

토픽은 `{ZMQ_TOPIC_ROOT}.{kind}.{device_key}.{msg_type}` 형식입니다. 예: `collector.robot.amr-reeman-1.data`

- `ZMQ_COLLECTOR_KINDS`는 토픽의 두 번째 조각(`kind`)과 글자 그대로 맞는 값만 받습니다. 쉼표로 여러 개를 적습니다(공백은 무시됩니다).
  ```env
  ZMQ_COLLECTOR_KINDS=robot,plc,amr
  ```
- 포워더는 이 값으로 ZMQ 구독 접두사(`collector.robot.`, `collector.amr.` …)를 만듭니다. 목록에 없는 `kind`의 메시지는 ZMQ 단계에서 버려지고 로그에도 남지 않습니다. 수집기가 정상 전송 중이어도 미들웨어에서는 "받은 것이 없다"로 보이는 가장 흔한 원인입니다.
- 값을 비우면 `collector.*` 전체를 구독합니다. 값을 적지 않으면 기본값 `plc`만 구독합니다.
- 장비 단위로 좁히려면 `ZMQ_DEVICE_KEYS`를 함께 씁니다. 이 경우 `collector.{kind}.{device_key}.{data|health}`만 구독합니다.
- 값을 바꾼 뒤에는 포워더를 재시작해야 합니다.

확인 순서:

1. 수집기가 실제로 보내는 토픽의 `kind`를 확인합니다(수집기 로그 또는 설정).
2. 그 `kind`가 `ZMQ_COLLECTOR_KINDS`에 있는지 봅니다. 없으면 추가하고 재시작합니다.
3. 포워더 로그에 `ipc:DATA collector.{kind}.{device_key}`가 보이면 구독은 통과한 것입니다.
4. 값이 OPC UA 태그 매핑 노드로 가지 않는다면 `tag map`의 `collectors[].kind`가 수집기 토픽의 `kind`와 같은지 확인합니다. 포워더는 `(kind, device_key, addr)`로 매핑을 찾기 때문에 셋 중 하나라도 다르면 매핑되지 않고 자동 노드로만 올라갑니다.

| 변수 | 기본값 | 설명 |
| --- | --- | --- |
| `ZMQ_COLLECTOR_KINDS` | `plc` | 구독할 collector 종류. 비우면 `collector.*` 전체 |
| `ZMQ_DEVICE_KEYS` | (빈 값) | 특정 `device_key`만 받을 때 |
| `NORTHBOUND_MODE` | (필수) | `opcua` 또는 `mqtt`. 비어 있으면 로그 후 종료 |
| `OPCUA_ENDPOINT` | `opc.tcp://0.0.0.0:4840/edge/` | `opcua` 모드의 북향 서버 주소 (LAN/개발 dial-in) |
| `OPCUA_NAMESPACE_URI` | `urn:middleware:edge:forwarder:tags` | 상위 시스템은 이 URI로 네임스페이스 번호를 찾습니다 |
| `OPCUA_AUTO_CREATE_NODES` | `true` | tag map에 없는 샘플도 자동 노출 |
| `OPCUA_UPDATE_PERIOD_MS` | `0` | 북향 노드 값 반영 주기. collector가 더 자주 보내도 이 간격으로만 갱신 (0 = 수신 즉시) |
| `OPCUA_REVERSE_CONNECT_ENABLED` | `false` | 중앙 고정 URL 로 Reverse Connect dial-out (북향 운영 경로) |
| `OPCUA_REVERSE_CONNECT_URL` | (빈 값) | 예: `opc.tcp://<CENTRAL_FIXED_IP>:4841` |
| `SOURCE_STALE_MS` | `10000` | 이 시간 동안 DATA가 없으면 해당 수집원 태그를 Uncertain 처리 (0 = 끔) |

전체 목록은 `.env.example`을 참고합니다.

### OPC UA Reverse Connect (북향 운영 경로)

현장 유동 IP에서도 **중앙 고정 IP(+포트)만**으로 실시간 OPC UA 세션을 유지한다. Tailscale/VPN 없이 현장 → 중앙 outbound TCP 만 연다.

**운영 결정:** 북향 실시간 경로는 Reverse Connect **1트랙**이다. `OPCUA_ENDPOINT` normal dial-in(중앙→현장)은 LAN/개발 점검용으로만 유지하고, 운영에서 현장 IP로 dial-out 하지 않는다.

#### 동작 순서

1. 중앙(또는 로컬 검증 listener)이 `OPCUA_REVERSE_CONNECT_URL` 포트에서 listen
2. 현장 forwarder 가 그 주소로 TCP 를 **먼저** 연결한 뒤 `ReverseHello` 전송
3. 이후 SecureChannel / Session / Subscription 은 기존 OPC UA Client/Server 와 동일
4. 끊기면 `OPCUA_REVERSE_CONNECT_RETRY_INTERVAL_S` 간격으로 재시도 (`MAX_RETRY=0` 이면 무한)

#### 설정

| 변수 | 기본값 | 설명 |
| --- | --- | --- |
| `OPCUA_REVERSE_CONNECT_ENABLED` | `false` | reverse dial-out 켜기 |
| `OPCUA_REVERSE_CONNECT_URL` | (빈 값) | 중앙 고정 주소. 예: `opc.tcp://<CENTRAL_FIXED_IP>:4841` |
| `OPCUA_REVERSE_CONNECT_ENDPOINT_URL` | (빈 값) | ReverseHello 안 EndpointUrl. 비우면 `OPCUA_ENDPOINT` 의 `0.0.0.0` → `127.0.0.1` |
| `OPCUA_REVERSE_CONNECT_RETRY_INTERVAL_S` | `5` | 실패/끊김 후 재시도 간격(초) |
| `OPCUA_REVERSE_CONNECT_MAX_RETRY` | `0` | 최대 재시도. `0` = 무한 |
| `OPCUA_REVERSE_CONNECT_TIMEOUT_S` | `10` | 중앙 TCP connect 타임아웃(초) |

방화벽: **현장 → 중앙 PORT outbound** 만 열면 된다. 현장 4840 inbound 는 운영 reverse 경로에 필요 없다.

`.env` 예:

```bash
NORTHBOUND_MODE=opcua
OPCUA_ENDPOINT=opc.tcp://0.0.0.0:4840/edge/
OPCUA_REVERSE_CONNECT_ENABLED=true
OPCUA_REVERSE_CONNECT_URL=opc.tcp://<CENTRAL_FIXED_IP>:4841
OPCUA_REVERSE_CONNECT_RETRY_INTERVAL_S=5
OPCUA_REVERSE_CONNECT_MAX_RETRY=0
```

#### 로컬 검증

중앙 AAS reverse listen 이 아직 없을 때, 이 레포 listener 로 현장 dial-out 을 확인한다.

```bash
# 터미널 1 — 중앙 역할 listener
python tester/opcua_reverse_listener.py --listen-port 4841

# 터미널 2 — .env 에 reverse 를 켠 뒤 forwarder
# OPCUA_REVERSE_CONNECT_ENABLED=true
# OPCUA_REVERSE_CONNECT_URL=opc.tcp://127.0.0.1:4841
python main.py
```

성공 시 listener 가 Session 을 열고 Objects 아래 샘플 노드를 browse/read 한다.

단위 테스트:

```bash
python -m unittest tests.test_reverse_connect -v
```

실패 로그 (`LOG_LEVEL=INFO`): `OPC UA reverse connect 실패` / `ReverseHello 전송` / `reverse connect 끊김`.

#### 구현·한계

- 사용 스택은 `asyncua` 서버다. **asyncua 공식 Reverse Connect API 는 아직 없다** (upstream PR 미머지).
- 본 레포는 OPC UA Part 6 ReverseHello 규격에 맞춰 `opcua_server/reverse_connect.py` 에서 dial-out 을 최소 구현하고, 연결 후 세션 처리는 asyncua `OPCUAProtocol` 에 맡긴다.
- 중앙 `camtic-aas-backend-viewer` reverse listen 은 **별도 구현**이 필요하다. 현장만으로는 로컬 listener 검증까지 가능하다.

### 북향 모드

`NORTHBOUND_MODE` 로 둘 중 하나만 고릅니다. 값이 비어 있으면 기본값으로 바꾸지 않고 `NORTHBOUND_MODE 가 비어 있습니다` 를 로그한 뒤 종료합니다.

| 모드 | 동작 |
| --- | --- |
| `opcua` | OPC UA 서버를 열고 값을 노드에 쓴다. MQTT 브로커에는 연결하지 않는다 |
| `mqtt` | 브로커로만 발행한다. OPC UA 서버는 열지 않는다 |

MQTT 토픽은 `{MQTT_TOPIC_ROOT}/{kind}/{device_key}/{name}` 입니다. 샘플은 주소, 소켓은 이름과 필드입니다. 수집원 상태는 마지막 세그먼트가 `health` 입니다.

```text
edge/robot/robot-1/S0004
edge/robot/robot-1/hw/cpu_temperature
edge/robot/robot-1/health
```

tag map 에 같은 소스가 있으면 첫 변환(scale/offset)을 적용한 값을 보냅니다. 매핑이 없는 샘플도 발행합니다. `OPCUA_UPDATE_PERIOD_MS` 는 두 모드 모두에서 값 반영 주기를 정합니다.

| 변수 | 기본값 | 설명 |
| --- | --- | --- |
| `MQTT_BROKER_HOST` / `MQTT_BROKER_PORT` | `127.0.0.1` / `1883` | `mqtt` 모드의 브로커 주소 |
| `MQTT_TOPIC_ROOT` | `edge` | 토픽 접두사 |
| `MQTT_QOS` | `0` | `0`, `1`, `2` |
| `MQTT_TLS` | `false` | `true` 이면 시스템 CA. 포트는 보통 `8883` |

### 외부 MQTT 명령 (PLC 1워드 쓰기)

`COMMAND_ENABLE=true` 로 켜면 **command map**(`command_map.json`)에 적힌 남향 토픽을 구독해 collector 에 `cmd_w` 를 보내고, collector `ack` 를 표가 정한 응답 토픽으로 돌려줍니다. 토픽·번지는 코드에 없고 이 표에서만 관리합니다. 북향 모드(`opcua`/`mqtt`)와 무관하게 동작합니다.

```mermaid
flowchart LR
    X[외부] -- "표의 topic 에 값 publish" --> B[command_bridge]
    B -- "ZeroMQ PUB middleware.gateway.cmd_w" --> C[collector-plc<br>write_allow 검사 후 PLC 쓰기]
    C -- "ZeroMQ PUB collector.plc.{device_key}.ack" --> F[forwarder SUB]
    F --> B
    B -- "표의 resp_topic" --> X
```

MQTT 접속은 **익명**입니다. `client_id` 와 `MQTT_USERNAME`/`MQTT_PASSWORD` 를 쓰지 않고(브로커가 ID 를 부여, clean session), 브로커 주소·TLS 만 `MQTT_*` 를 따릅니다. 브로커가 익명 접속을 허용해야 하며, 접근 제어는 네트워크·브로커 설정에서 합니다.

#### command map (`command_map.json`)

`COMMAND_MAP_FILE` 로 경로를 정합니다. `command_map.example.json` 을 복사해 씁니다.

```json
{
  "resp_topic": "edge/test/resp",
  "commands": [
    {
      "id": "test-d2200",
      "topic": "edge/test/cmd/d2200",
      "kind": "plc",
      "device_key": "plc-modbus-tcp-1",
      "addr": "D2200",
      "min": 0,
      "max": 1,
      "timeout_ms": 3000
    }
  ]
}
```

| 필드 | 설명 |
|------|------|
| `id` | 행 이름 (응답에 실림, 중복 불가) |
| `topic` | 구독할 남향 토픽. 와일드카드 불가, 정확히 일치. 행끼리 중복 불가 |
| `resp_topic` | 결과 토픽. 생략하면 파일 최상위 `resp_topic`. 어떤 `topic` 과도 같을 수 없다 |
| `kind`, `device_key` | 쓸 collector. `.` 불가. `kind` 는 `ZMQ_COLLECTOR_KINDS` 에 있어야 ACK 를 받는다 |
| `addr` | 쓸 번지. 단일 워드만 (`D2200`). 비트·구간 불가 |
| `min`, `max` | (선택) 값 허용 범위. collector `write_allow` 와 별개로 미들웨어에서도 거부 |
| `timeout_ms` | (선택) collector 에 보낼 허용 소요. 생략 시 `COMMAND_TIMEOUT_MS` |
| `enabled` | (선택) `false` 면 구독하지 않는다 |

표를 바꾼 뒤에는 재시작합니다. 잘못된 표는 기동 시 오류로 알려 줍니다 (`COMMAND_ENABLE=false` 면 파일을 읽지 않는다).

#### 명령·응답

대상은 **토픽이 고릅니다**. payload 에는 값만 싣습니다 (정수만 보내도 됨). `addr`/`device_key`/`kind` 를 payload 에 넣으면 거부합니다.

```text
토픽 edge/test/cmd/d2200   payload {"request_id": "abc-1", "value": 1}   또는   1
```

`request_id` 는 생략하면 자동 생성합니다. 응답은 표의 `resp_topic` 으로 갑니다.

```json
{"id": "test-d2200", "request_id": "abc-1", "status": "ok", "code": "S-0000", "reason": null, "results": [{"addr": "D2200", "value": 1, "error": null}]}
```

| status | 의미 |
|--------|------|
| `ok` | collector 가 PLC 에 썼다 |
| `rejected` | 요청 결함. 미들웨어 형식·범위 오류(`E-4101`) 또는 collector 거부(`E-4106` 허용 번지 밖, `E-4103` 모르는 device 등) |
| `error` | 처리 중 실패 (PLC 미연결 `E-1001` 등) |
| `timeout` | `COMMAND_ACK_WAIT_S` 안에 ACK 없음. **쓰기 반영 여부 불명** → 이후 DATA 값으로 확인 |

동작 규칙:
- 허용 번지 판단은 collector 의 `plc_setting.json` `write_allow` 가 합니다. 미들웨어는 형식과 표의 `min`/`max` 만 봅니다.
- 같은 `request_id` 는 행마다 한 번만 보냅니다. 처리 중 재수신은 무시, 끝난 뒤 재수신은 이전 응답을 다시 발행합니다.
- **retain 된 명령은 무시**합니다 (재접속 때 옛 명령이 재실행되는 것을 막기 위해). 구독은 clean session 입니다.
- 명령 PUB 은 미들웨어가 bind 합니다 (`COMMAND_ZMQ_PUB_ENDPOINTS`, 기본 `tcp://0.0.0.0:5555`). collector 의 `ZMQ_SUB_ENDPOINT` 와 맞춥니다. 같은 PUB 에 붙은 다른 collector 의 거부 ACK 는 `kind`/`device_key` 가 달라 무시합니다.
- 브로커가 내려가 있어도 forwarder 는 계속 돌고 paho 가 재접속합니다. 표가 비었거나 PUB bind 에 실패하면 브리지만 끕니다.
- `middleware.gateway.cmd_w` (ZeroMQ) 는 collector 와 맞춘 프로토콜 상수라 표에 두지 않습니다.

확인:

```bash
python tester/mqtt_cmd.py test-d2200 1
```

### 수신 메시지 로그

| 출력 | 위치 | 설정 |
| --- | --- | --- |
| 요약 (메시지당 한 줄) | 콘솔 / journal | `IPC_LOG_SUMMARY=true` |
| 전문 (헤더+body JSON) | `{프로젝트 루트}/data/logs/{device_key}/{YYYY-MM-DD}.log` | `IPC_LOG_FILE=true` |

```text
# 콘솔
2026-10-12 17:50:01 [INFO] ipc: DATA collector.plc.plc-mitsubishi-1 samples=5 errors=1
2026-10-12 17:50:01 [INFO] ipc: HEALTH collector.plc.plc-mitsubishi-1 device_ok=False reason=E-1001

# data/logs/plc-mitsubishi-1/2026-10-12.log (프로젝트 루트 기준)
2026-10-12T17:50:01.123 [DATA] collector.plc.plc-mitsubishi-1 {"msg_id":"…","collector_address":"plc-mitsubishi-1","msg_type":"data","msg_body":{…},…}
```

- 폴더 이름은 토픽 `collector.{kind}.{device_key}.{msg_type}`의 `device_key`입니다. 새 장비가 들어오면 폴더가 자동으로 생깁니다. 경로에 쓸 수 없는 문자(`/`, `..` 등)는 `_`로 바뀝니다.
- 파일명 날짜 기준으로 보관 기간이 지난 파일을 지웁니다. 이 프로세스가 기록한 device_key 폴더 안의 `YYYY-MM-DD.log`만 대상입니다. 스케줄은 `.env`로 정합니다.

  | 변수 | 기본값 | 설명 |
  | --- | --- | --- |
  | `IPC_LOG_RETENTION_DAYS` | `7` | 오늘 포함 최근 N일만 보관 (0 = 삭제 안 함) |
  | `IPC_LOG_CLEAN_HOUR` | `3` | 매일 이 시각(로컬, 0~23)에 정리 |
  | `IPC_LOG_CLEAN_ON_START` | `true` | 기동 후 device 폴더를 처음 기록할 때도 정리 |
- `data/logs`는 프로젝트 루트(`main.py`가 있는 폴더) 기준이며, 실행 위치(cwd)와 무관합니다. 없으면 자동으로 만듭니다.
- 쓰기에 실패하면 에러 로그를 남기고 60초마다 다시 시도하며, 서비스는 계속 동작합니다.

## 북향 주소 공간

```text
Objects
├── Factory/Line01/Press01      ← tag map (경로·이름·형식·단위 고정)
│   ├── Temperature
│   └── ProductionCount
├── Collectors                  ← auto 노드: {OPCUA_AUTO_ROOT}/{kind}/{device_key}/{addr}
│   ├── robot
│   │   └── robot-1
│   │       ├── Identification
│   │       │   ├── AasId         collector 헤더 상수
│   │       │   ├── GlobalAssetId
│   │       │   └── DeviceKey
│   │       └── S0004
│   └── plc
│       └── plc-mitsubishi-1
│           ├── D100
│           └── D800.0
└── _Forwarder                  ← 상태 노드 (예약 이름)
    ├── StartTime / TagCount / LastUpdateTime
    ├── MessagesReceived / MessagesInvalid
    └── Sources/{kind}/{device_key}
        ├── DeviceOk            collector HEALTH 의 device_ok
        ├── Stale               SOURCE_STALE_MS 동안 DATA 없음
        ├── Reason              마지막 HEALTH 실패 코드 (예: E-1001)
        └── LastDataTime
```

- 변수 NodeId는 `ns=<namespace>;s=<tag_id>`로 고정됩니다. auto 노드의 tag_id는 `{kind}.{device_key}.{addr}` 입니다 (예: `plc.plc-mitsubishi-1.D100`).
- 값의 SourceTimestamp는 collector DATA의 `sample_ms`, ServerTimestamp는 forwarder 반영 시각입니다.
- 상위 시스템에서 값을 쓰는 것은 허용하지 않습니다.

### tag map

collector 샘플 `(kind, device_key, addr)`을 북향 노드에 연결합니다. 운영에서는 tag map으로 경로를 고정하고 auto 노드는 끄는 것(`OPCUA_AUTO_CREATE_NODES=false`)을 권장합니다.

태그는 collector 안에 둡니다. `kind` 와 `device_key` 는 헤더를 따르고, `node` 는 `browse_root` 아래 브라우저 경로입니다. `node_root` 가 있으면 그 뒤에 `node` 를 붙여 NodeId 를 만듭니다. `link` 를 false 로 두면 경로만 만들고 NodeId 는 만들지 않습니다. 로더는 이 블록을 펼친 뒤 `tag_id`, NodeId, 브라우저 경로를 맵 전체에서 한 번씩만 허용합니다.

```json
{
  "collectors": [
    {
      "kind": "plc",
      "device_key": "plc-mitsubishi-1",
      "aas_id": "urn:example:aas:plc:01",
      "global_asset_id": "urn:example:asset:plc:01",
      "browse_root": "Factory",
      "node_root": "ns=1;s=Factory",
      "tags": [
        {
          "id": "line01.press01.temperature",
          "addr": "D100",
          "node": "Line01/Press01/Temperature",
          "type": "Double",
          "unit": "°C",
          "description": "프레스 1호기 금형 온도",
          "scale": 0.1
        }
      ]
    }
  ]
}
```

펼치면 경로는 `Factory/Line01/Press01`, 이름은 `Temperature`, NodeId 는 `ns=1;s=Factory/Line01/Press01/Temperature` 입니다.

- `addr` 는 collector 가 DATA 에 싣는 `addr` 문자열과 같아야 합니다 (`D100`, `D800.0`, `D101~102` …). 소켓 필드는 `socket` 과 `field` 를 같이 적습니다.
- `type`: `Boolean`, `SByte`, `Byte`, `Int16`, `UInt16`, `Int32`, `UInt32`, `Int64`, `UInt64`, `Float`, `Double`, `String`, `DateTime`
- `scale` / `offset`: 제공값 = 원본값 × `scale` + `offset` (숫자만). 소수가 나오면 `type` 을 `Double` / `Float` 로 둡니다. 정수 형식이면 반올림합니다.
- 같은 샘플을 여러 태그에 연결할 수 있습니다. 브라우저 경로 첫 세그먼트로 `_Forwarder` 는 쓸 수 없습니다.
- 맨 위에 `tags` 배열만 있는 예전 파일도 읽습니다. `tag_map.example.json` 이 그 형식입니다.

tag map 파일 하나가 이 프로세스의 표입니다. 그 안에 자산과 태그를 여러 개 둘 수 있습니다. 파일을 자산마다 쪼개지 않습니다.

### collector 헤더 (AAS 표시)

개별 라이브 값에 AAS 태그를 달지 않습니다. tag map `collectors` 는 ZeroMQ 로 올라오는 **collector id 헤더**입니다. `(kind, device_key)` 로 조회해 `aas_id` 를 붙이고, 그 collector 객체 아래에 Identification 을 한 번 둡니다.

토픽 `collector.robot.robot-1.data` / body `device_key=robot-1` → 헤더의 `aas_id` → 북향 `Collectors/robot/robot-1/Identification/AasId`.

```json
{
  "collectors": [
    {
      "kind": "robot",
      "device_key": "robot-1",
      "aas_id": "urn:example:aas:hyundai:hh7:pickplace:01",
      "global_asset_id": "urn:example:asset:hyundai:hh7:pickplace:01"
    }
  ]
}
```

- 샘플(`S0004` 등)마다 헤더를 쓰지 않습니다. collector 한 대에 행 하나입니다. 그 행의 `tags` 가 그 장비의 북향 노드입니다.
- `.env` 나 DATA 토픽에 AAS id 를 싣지 않습니다. 키는 이 표에만 둡니다.
- `browse_root` 와 `node_root` 는 그 collector 의 태그가 공유하는 접두입니다. 비우면 태그의 `node` 가 경로 전부입니다.
- 헤더가 없는 collector 는 값만 나가고 Identification 은 없습니다.
- BrowseName 은 `Identification`, `AasId`, `GlobalAssetId`, `DeviceKey`. NodeId 예: `ns=;s=Collectors/robot/robot-1/Identification/AasId`.
- AAS Property 매칭은 상위 뷰어가 합니다.

### auto 노드 형식

| 샘플 `type` | OPC UA 형식 |
| --- | --- |
| `bit` | Boolean |
| `word` | Int16 (collector-plc는 signed16으로 디코드) |
| `int`, `long word` | Int64 |
| `ascii` | String |
| `u8`/`i8`/`u16`/`i16`/`u32`/`i32`/`u64`/`i64`/`f32`/`f64` (robot 메모리 맵) | 대응하는 정수/실수 형식 |
| `str` (robot `literals`) | String |
| 그 외 | 값의 파이썬 타입으로 추론 (배열은 지원하지 않음) |

### 품질 상태

| 상황 | 품질 | 값 |
| --- | --- | --- |
| 시작 후 아직 값 없음 | `BadWaitingForInitialData` | 없음 |
| 정상 수신 | `Good` | 현재 값 |
| 샘플 `error` = `E-2203` (주소 범위 밖) | `BadOutOfRange` | 없음 |
| 샘플 `error` = `E-1xxx` / `E-4xxx` / 기타 | `BadNotConnected` / `BadConfigurationError` / `BadDeviceFailure` | 없음 |
| 노드 형식으로 변환 불가 | `BadTypeMismatch` | 없음 |
| HEALTH `device_ok=false` 또는 `SOURCE_STALE_MS` 동안 DATA 없음 | `UncertainLastUsableValue` | 마지막 정상 값 |

다음 DATA를 받으면 다시 `Good`이 됩니다.

## 관리 페이지

포워더와 같은 프로세스에서 연다. 수집원 목록은 메모리에만 있으므로 화면용 프로세스를 따로 두지 않는다. `ADMIN_PORT` 가 이미 쓰이고 있으면 오류 로그만 남기고 수신과 북향은 계속한다.

기본 주소는 `http://127.0.0.1:8088/` 이다.

- 구독 주소, tag map 에 적힌 collector, 최근에 DATA/HEALTH 가 온 collector
- 이번 실행의 수신 요약과 `data/logs/{device_key}` 파일의 마지막 줄
- 북향 모드, MQTT 토픽 접두사, ZeroMQ 주소와 구독 필터, OPC UA 주소

저장은 `.env` 의 해당 키만 바꾼다. 주석과 tag map 은 그대로 둔다. MQTT 비밀번호는 다시 보여 주지 않고, 입력한 경우에만 덮어쓴다. 적용은 페이지의 재시작이다. 프로세스가 소켓을 닫고 같은 명령으로 다시 뜬다.

`ADMIN_TOKEN` 이 있으면 `/api/` 요청에 `X-Admin-Token` 헤더가 필요하다. `ADMIN_HOST` 를 루프백 밖으로 열 때는 토큰을 둔다.

| 변수 | 기본값 | 설명 |
| --- | --- | --- |
| `ADMIN_ENABLE` | `true` | 관리 페이지를 연다 |
| `ADMIN_HOST` | `127.0.0.1` | 바인드 주소 |
| `ADMIN_PORT` | `8088` | 바인드 포트 |
| `ADMIN_TOKEN` | (빈 값) | 비어 있으면 토큰을 검사하지 않는다 |

## 로컬 스모크 테스트

collector나 PLC 없이 확인할 수 있습니다. 터미널 3개를 씁니다 (collector-plc와 포트가 겹치므로 동시에 띄우지 않습니다).

```bash
# 1) forwarder (예시 tag map 사용)
TAG_MAP_FILE=tag_map.example.json python main.py

# 2) 가짜 collector: collector.plc.plc-sim-1.{data,health} 를 0.5초마다 PUB
python tester/fake_collector.py --period-ms 500
#    --count 10 --health-fail : 10회 송신 후 device_ok=false 를 보내고 종료

# 3) 북향 서버 조회 (2초마다 반복)
python tester/opcua_reader.py --watch 2
```

UaExpert 등에서 `opc.tcp://<엣지 IP>:4840/edge/`로 접속해도 됩니다 (보안 없음 모드).

## 서비스 등록 (Linux)

`.venv` 와 `.env` 를 만든 뒤, 프로젝트 루트에서 등록합니다. 유닛은 현재 경로를 기준으로 생성됩니다 (`systemd/*.service` 는 `/opt` 고정 설치 예시).

```bash
sudo bash service_add.sh
journalctl -u middleware-edge-forwarder -f
```

- `/etc/systemd/system` 에 시스템 유닛을 등록하고 `multi-user.target` 으로 부팅 시 자동 기동합니다. `data/logs` 쓰기 권한과 맞춥니다.
- collector-plc / collector-robot-modbus 가 같은 장비에 있으면 부팅 시 그 다음에 기동합니다. 없어도 등록은 됩니다.
- 제거: `sudo systemctl disable --now middleware-edge-forwarder && sudo rm /etc/systemd/system/middleware-edge-forwarder.service && sudo systemctl daemon-reload`

## 개발 현황 / 이후 검토

- [x] ZeroMQ SUB로 collector DATA/HEALTH 수신 (다중 엔드포인트, kind/device 필터)
- [x] tag map 기반 북향 노드 + auto 노드
- [x] 값 형식 변환, scale/offset, 품질 상태, SourceTimestamp 전달
- [x] HEALTH·수신 공백을 Uncertain 품질과 `_Forwarder` 상태 노드에 반영
- [x] tag map `collectors` 헤더(collector id → aas_id)를 북향 `Identification` 으로 노출
- [x] `NORTHBOUND_MODE=opcua|mqtt`. 한 번에 하나만 북향으로 보낸다
- [ ] IPC 방식 확정 (ZeroMQ 유지 시 collector별 엔드포인트/포트 규칙 정리)
- [ ] 북향 보안 (인증서·사용자 인증). 현재는 NoSecurity
- [ ] 표준 단위 코드(UNECE)·AnalogItemType 적용 (`middleware_gateway_opc_ua` catalog 참고)
- [ ] tag map 변경 시 재시작 없이 반영
- [x] 1차원 배열 샘플. auto 노드와 tag map `Double[]`. 라이다 거리처럼 숫자 리스트를 `Double[]` 로 올린다. 2차원 이상, 지도 이미지, 포인트클라우드는 대상이 아니다
