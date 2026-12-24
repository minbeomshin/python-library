# messaging

여러 프로세스와 서버가 메시지로 통신하기 위한 코어 패키지.
지금은 메시지 형식(봉투, 코덱), 전송 계약(`ITransport`), 테스트용 메모리 구현, 같은 서버 안의 프로세스끼리 쓰는 LOCAL 버스, 서버 간에 쓰는 Redis Streams 구현, TTL이 있는 상태 저장소(`IStateStore`)가 들어 있다. 런타임(핸들러 디스패치, 요청·응답)은 이후에 추가한다.

선택 설치 항목이다. 쓰려면 `python-library[messaging]`으로 설치한다(pydantic과 redis-py가 함께 설치된다).

## 클래스 구조

```
protocol/
  Envelope (pydantic)             # 라우팅·추적 정보. 필드 구성은 CloudEvents를 참고했다
  Message[P] (pydantic)           # 봉투 + 페이로드(pydantic 모델)
  E_MESSAGE_KIND (StrEnum)        # event · command · request · reply
  E_STATUS (StrEnum)              # REPLY의 상태 코드
  Address                         # 논리 주소 생성 (evt. · cmd. · inst. · session. · inbox. · dlq. · sys.)
  StreamCodec                     # 메시지 ↔ 이름 있는 문자열 필드

transport/
  TransportFactory                # 부품 팩토리로 전송을 조립한다. 런타임은 이것과 ITransport만 받는다
  ITransport (ABC)                # send · receive · ack · touch · release · reject · delete_address
  └── StreamTransport             # 전송 계약의 규칙(DLQ, attempt, 재시작 복구 커서)을 지키고 브로커 명령은 IStreamClient에 맡긴다
  ITransportInfoFactory (ABC)     # 백엔드 하나의 부품 묶음을 만든다 (Abstract Factory)
  ├── InMemoryTransportInfoFactory
  ├── LocalTransportInfoFactory   # LOCAL 버스 서버의 주소와 authkey만 들어 자식 프로세스로 넘길 수 있다
  └── RedisStreamTransportInfoFactory
  IStreamClient (ABC)             # 브로커 명령만 담는다
  ├── InMemoryStreamClient        # 메모리 버스. 여러 전송이 하나를 함께 쓴다. retention을 주면 처리가 끝난 항목을 지운다(기본은 지우지 않음)
  ├── LocalStreamClient           # LOCAL 버스 서버의 InMemoryStreamClient에 multiprocessing proxy로 명령을 넘기는 어댑터
  └── RedisStreamClient           # redis-py 어댑터. 여러 전송이 하나를 함께 쓴다. 소유자·전달 횟수를 확인하고 바꾸는 동작은 Lua 스크립트 하나로 실행한다
  LocalBusServer                  # LOCAL 버스(InMemoryStreamClient)를 서버 프로세스 하나에 띄우고 내린다
  StreamEntry (frozen dataclass)  # IStreamClient가 가져온 항목 한 건
  Delivery (frozen dataclass)     # 받은 메시지 한 건 (봉투, 받은 필드 그대로(읽기 전용), ack 정보). pickle할 수 있다

store/
  IStateStore (ABC)               # put · put_if_absent · get · delete · delete_if_equals · refresh_if_equals · scan. TTL이 있는 짧은 상태
  ├── InMemoryStateStore          # 테스트용. 스레드 안전, 가짜 시계로 만료를 확인한다
  └── RedisStateStore             # redis-py 어댑터 (SET PX · SET NX PX · GET · DEL · SCAN MATCH + MGET). 값을 비교하고 바꾸는 동작은 Lua 스크립트 하나로 실행한다
  StateTtl                        # TTL 규칙 (0 이하 거부, 밀리초 올림)
```

백엔드는 `transport/<백엔드>/` 아래에 `IStreamClient` 구현과 `ITransportInfoFactory` 구현 한 쌍으로 둔다. 백엔드를 바꿀 때는 진입점에서 부품 팩토리만 바꾸고, 계약 규칙은 `StreamTransport`를 그대로 쓴다.

---

## 메시지 종류와 주소

| 종류 | 받는 쪽 | 주소 예 |
|---|---|---|
| EVENT | 구독한 서비스마다 인스턴스 하나 | `Address.event("normalization")` → `evt.normalization` |
| COMMAND | 대상 서비스의 인스턴스 하나 | `Address.command("extractor")` → `cmd.extractor` |
| REQUEST | 대상 서비스의 인스턴스 하나, 봉투의 `reply_to`로 응답 | `cmd.<서비스>` |
| REPLY | 요청한 인스턴스 | `Address.inbox("gateway/host-a/0")` → `inbox.gateway/host-a/0` |

특정 인스턴스로 보낼 때는 `Address.instance(...)`(`inst.`)를, 어느 인스턴스가 맡았는지 모르는 세션으로 보낼 때는 `Address.session(...)`(`session.`, 아래 "세션 주소")을, 전달 횟수가 `max_deliveries`를 넘긴 메시지는 `Address.dlq(...)`(`dlq.`)를 쓴다.

---

## 사용법

```python
from datetime import timedelta

from pydantic import BaseModel

from python_library.messaging.protocol import Address, E_MESSAGE_KIND, Envelope, Message
from python_library.messaging.transport import InMemoryTransportInfoFactory, TransportFactory


class NormalizeFile(BaseModel):
    path: str


factory = TransportFactory(InMemoryTransportInfoFactory())
client = factory.create_transport("client/host-a/0")
worker = factory.create_transport("normalizer/host-b/0")

envelope = Envelope.new("normalization.file", 1, E_MESSAGE_KIND.COMMAND, "client/host-a/0")
client.send(Address.command("normalizer"), Message(envelope=envelope, payload=NormalizeFile(path="raw/a.pcap")))

for delivery in worker.receive(Address.command("normalizer"), "normalizer", max_count=10, timeout=timedelta(seconds=1)):
    message = delivery.decode(NormalizeFile)
    ...
    worker.ack(delivery)
```

`Envelope.new()`는 UUIDv7 ID와 현재 시각을 채운다. `correlation_id`를 주지 않으면 새 흐름의 시작으로 보고 자기 ID를 쓴다. 봉투의 `time`과 `deadline`은 시간대가 있는 `datetime`만 받는다.

`Message`의 `payload`에는 pydantic 모델 인스턴스를 넣는다. payload 타입이 정해지지 않은 `Message`(타입 인자 없음, `Message[Any]`, `Message[BaseModel]`)에 dict를 넣으면 `ValidationError`가 난다. `Message[모델]`과 그 하위 클래스는 dict나 JSON에서도 만들 수 있다. 이때 타입 인자는 실제 payload 모델로 준다. 여러 모델의 공통 상위 모델로 주면 dict나 JSON에서 만들 때 상위 모델의 필드만 남고 나머지는 오류 없이 사라진다.

---

## 전송 계약

모든 백엔드(`StreamTransport`와 그 백엔드의 `IStreamClient`)는 아래 동작을 지킨다. `tests/test_messaging/test_transport_contract.py`가 이것을 확인한다. 다만 기다리는 중에 넘겨받을 메시지가 생기면 깨어나는 동작은 실제 시간이 지나야 해서(메모리 하네스는 가짜 시계를 쓴다) 구현별 테스트(`test_in_memory_transport.py`, `test_local_transport.py`, `test_redis_stream_transport.py`)에서 확인한다. 새 구현은 이 동작에 해당하는 테스트를 따로 만든다.

계약은 Redis Streams, Kafka Share Group처럼 메시지 단위로 ack하는 브로커라면 지킬 수 있는 만큼만 보장한다. 브로커를 바꿔도 이 계약에 기대는 코드는 그대로 동작해야 하기 때문이다. 구현이 더 강하게 보장하는 동작은 아래 "구현별 보장"에 적고 구현별 테스트에서 확인한다. 런타임과 핸들러는 그 동작에 기대지 않는다.

- 보낸 메시지는 받는 쪽이 아직 읽기 전이어도 남는다. `send()`는 봉투의 `attempt`를 1로 적는다. 다시 전달한 횟수는 전송이 센다.
- 전송을 만들 때 `claim_idle`(기본 30초)과 `max_deliveries`(기본 5)를 받는다. `claim_idle`이 0 이하이거나 `max_deliveries`가 1보다 작으면 `ValueError`를 던진다. 같은 그룹의 소비자는 같은 `claim_idle`과 `max_deliveries`를 쓴다. 넘겨받을지와 DLQ로 옮길지를 읽는 쪽의 값으로 판단하기 때문이다(Redis `XAUTOCLAIM`도 같다).
- 소비자 이름은 동시에 살아 있는 전송 객체마다 달라야 한다. 같은 이름의 전송 객체를 새로 만들면 재시작으로 보고 이전 객체가 처리 중인 메시지를 곧바로 가져가는 구현이 있기 때문이다. 스레드마다 전송 객체를 두면 이름에 스레드 번호를 붙인다.
- `ack()`, `touch()`, `release()`, `reject()`는 그 `Delivery`를 받은 전송 객체로 부른다. `Delivery`를 다른 프로세스로 넘겨 처리해도 결과는 받은 쪽 전송 객체로 알린다. 메시지를 가져간 소비자만 결과를 알릴 수 있는 브로커(Kafka Share Group)가 있다.
- `receive()`는 `max_count`가 1보다 작으면 `ValueError`를 던진다. 가져올 메시지가 없으면(읽을 수 없는 메시지만 있었어도) `timeout`까지 기다린 뒤 빈 목록을 돌려준다.
- 같은 그룹 안에서는 메시지 하나를 소비자 하나만 받는다. 그룹이 다르면 각 그룹이 모두 받는다.
- 그룹이 주소를 처음 읽으면, 그룹이 생기기 전에 보낸 메시지까지 주소에 남아 있는 메시지를 처음부터 받는다(Redis의 `XGROUP CREATE ... 0`). 서비스가 처음 뜨기 전에 쌓인 명령을 잃지 않기 위해서다. 새로 구독한 서비스가 이벤트를 어디까지 거슬러 받는지는 주소의 보관 정책이 정한다.
- 그룹을 `None`으로 읽으면 그 주소를 혼자 읽는 소비자로 본다(inbox, inst 주소).
- 처리하던 프로세스가 죽거나 재시작해 ack하지 못한 메시지는 `claim_idle`이 지나면 같은 그룹의 소비자가 받는다(아래 넘겨받기). 넘겨받을 메시지를 주기적으로 찾는 구현(Redis)은 그 주기만큼 늦을 수 있다. 재시작한 소비자가 곧바로 돌려받는 것은 계약이 아니다.
- 받은 뒤 `claim_idle` 넘게 ack하지 않은 메시지는 같은 그룹의 소비자가 넘겨받는다. 받았던 소비자 자신도 다시 가져가므로, 인스턴스가 하나뿐이어도 처리하다 멈춘 메시지가 남지 않는다. 기다리는 중에 넘겨받을 수 있는 메시지가 생기면 `timeout`을 다 채우지 않고 돌려준다. Redis 구현은 블로킹 읽기가 새 항목에만 깨어나므로, 기다리는 동안에는 넘겨받을 메시지(release한 메시지 포함)를 주기적으로 확인하고 그 주기만큼 늦게 돌려줄 수 있다.
- `claim_idle`보다 오래 걸리는 처리는 중간에 `touch()`를 부른다. 넘겨받는 시점이 지금부터 `claim_idle` 뒤로 미뤄지고 `attempt`는 오르지 않는다. 이미 ack나 release를 했거나 다른 소비자에게 넘어간 메시지면 `False`를 돌려주므로, 그때는 처리를 멈춘다.
- 같은 그룹으로 다시 전달될 때마다(release, 넘겨받기, 재시작 복구) `envelope.attempt`가 1씩 오른다. Redis Streams의 전달 횟수(delivery count)에 해당한다.
- 같은 그룹에 `max_deliveries`번 넘게 전달하게 되는 메시지는 돌려주지 않고 DLQ 주소로 옮긴다. 처리하던 프로세스를 죽이는 메시지는 핸들러가 막을 수 없어서, 재시작할 때마다 다시 전달되는 것을 전송이 막는다. `release()`로 다시 시도한 횟수도 여기에 들어간다. DLQ 주소를 읽을 때는 이 한도를 적용하지 않는다. DLQ에서 몇 번 다시 시도할지는 운영자가 정한다.
- `release()`는 메시지를 같은 그룹에서 곧바로 다시 가져갈 수 있게 돌려놓는다. 다른 그룹에는 영향이 없다.
- `reject()`는 받은 필드를 DLQ 주소(`Address.dlq_for(address, group)`)로 옮기고 원본은 ack한다. 이 버전이 모르는 필드도 남기고, `attempt`에 이 그룹으로 다시 전달된 횟수를 더하며, 다시 보낼 곳을 알 수 있게 `origin_address`와 `origin_group` 필드를 더한다. DLQ에는 최소 한 번 들어간다. DLQ에 쓰는 일과 원본 ack를 한 번에 할 수 없는 브로커가 있어서, 같은 전달을 다시 reject하면 DLQ에 사본이 더 남을 수 있다. DLQ를 읽는 쪽도 봉투의 `id`로 중복을 거른다. DLQ 주소에서 받은 메시지를 reject하면 다시 옮기지 않고 ack만 하므로, 원본과 원래 주소는 그 DLQ에 그대로 남는다.
- `claim_idle`이 지나 다른 소비자가 넘겨받은 뒤나, 이미 `release()`한 뒤에는 그 전달로 `touch()`, `release()`를 불러도 아무 일도 일어나지 않는다. `reject()`도 원본의 처리를 바꾸지 않는다. release한 메시지는 같은 그룹에 다시 전달되고, 넘겨받은 소비자의 전달은 그대로 유효하다. 다만 DLQ에 사본이 남을 수 있다. 넘겨받은 소비자의 처리를 방해하지 않기 위해서다. `ack()`는 처리가 끝났다는 뜻이므로 그대로 반영한다.
- 봉투를 읽을 수 없거나(지원하지 않는 `specversion`, `content_type` 포함) 페이로드가 없거나 JSON이 아닌 메시지는 돌려주지 않고 DLQ 주소로 옮긴다. 같은 배치의 다른 메시지는 그대로 받는다. DLQ 주소를 읽을 때는 다시 옮기지 않고 ack만 하므로, 원본은 그 DLQ 주소에 그대로 남는다. 이런 항목은 전송의 `receive()`로는 받을 수 없으므로 저장소를 직접 조회한다(`InMemoryStreamClient.entries()`, `LocalStreamClient.entries()`, Redis `XRANGE`).
- `delete_address()`는 주소에 남은 메시지와 모든 그룹의 상태(처리 중인 메시지 포함)를 지운다. 없는 주소여도 오류가 나지 않는다. 지운 주소로 다시 보내면 새 주소처럼 모든 그룹이 처음부터 받는다. 지우기 전에 받은 전달로 `ack()`, `touch()`, `release()`, `reject()`를 불러도 오류가 나지 않고 `touch()`는 `False`를 돌려준다. DLQ로 옮긴 메시지는 DLQ 주소에 남는다. 지운 뒤에 온 `send()`와 `receive()`(기다리고 있던 것 포함)는 주소를 다시 만든다.
- 전달 보장은 최소 한 번이다. 같은 메시지가 두 번 올 수 있으므로 받는 쪽은 봉투의 `id`로 중복을 거른다.

DLQ의 메시지를 `send(origin_address, ...)`로 다시 보내면 `attempt`는 1부터 다시 센다. 그리고 그 주소를 읽는 모든 그룹이 다시 받는다. 이벤트 주소라면 실패한 그룹뿐 아니라 이미 처리한 그룹도 받으므로, 받는 쪽의 중복 제거에 기대야 한다. 실패한 그룹에만 다시 보내는 기능은 아직 없다.

### 세션 주소

`Address.session("s-01")`(`session.s-01`)은 그 세션을 맡은 인스턴스만 읽는 주소다. 보내는 쪽은 어느 인스턴스가 맡았는지 몰라도 된다. 세션마다 주소가 새로 생기므로, 세션이 끝나면 `delete_address()`로 지운다. 지우지 않으면 세션마다 스트림 키와 그룹 상태가 남는다.

지운 뒤에 늦게 도착한 `send()`(재생이 끝나는 순간에 보낸 정지 명령 등)는 주소를 다시 만들고, 읽는 쪽이 없어 자동으로 지워지지 않는다. 그래서 상태 저장소에 둔 세션의 주인 기록으로 양쪽이 순서를 맞춘다.

| 누가 | 순서 |
|---|---|
| 세션을 맡은 쪽 | 읽기를 멈춘다 → 주인 기록을 지운다 → 주소를 지운다 |
| 보내는 쪽 | `send()` → 주인 기록을 확인한다 → 없으면 주소를 지운다 |

```python
# 세션을 맡은 쪽: 이 주소를 receive하는 스레드를 멈춘 뒤에 부른다
owner_key = f"session-owner:{session_id}"
if store.delete_if_equals(owner_key, owner) or store.get(owner_key) is None:
    transport.delete_address(Address.session(session_id))  # 다른 인스턴스가 맡고 있으면 지우지 않는다

# 보내는 쪽
transport.send(Address.session(session_id), message)
if store.get(f"session-owner:{session_id}") is None:
    transport.delete_address(Address.session(session_id))  # 이미 끝난 세션이다
```

보내는 쪽이 확인할 때 주인 기록이 있었다면 세션을 맡은 쪽의 주소 삭제가 그 뒤에 오고, 없었다면 보내는 쪽이 지운다. 어느 쪽이든 늦은 메시지는 남지 않는다. 두 단계의 순서를 바꾸면(주소를 먼저 지우기, 확인한 뒤에 보내기) 이 보장이 깨진다.

- 주인 기록이 생기기 전에 보낸 명령은 보내는 쪽이 지운다. 세션을 맡은 쪽이 수락한 뒤에만 이 주소로 보낸다.
- 주인 기록이 없으면 끝난 세션으로 본다. TTL이 지나 만료된 때도 같으며, 보내는 쪽은 이때도 주소를 지운다. 그래서 세션을 맡은 쪽은 TTL보다 충분히 짧은 주기로 `refresh_if_equals()`를 부르고, `False`를 받으면 읽기를 멈추고 세션을 끝낸다. 만료된 세션을 이어 가면 그사이에 온 명령을 잃은 채로 돈다.
- 세션을 맡은 쪽이 죽으면 주소가 남는다. 주인 기록이 만료된 것을 확인한 쪽이 주소를 지운다. 확인할 쪽까지 함께 죽으면 키가 남을 수 있다.
- 읽을 때는 그룹을 `None`으로 두지 않고 서비스 이름을 준다. 그룹이 없으면 처리하지 못한 메시지가 세션마다 다른 DLQ(`dlq.session.<세션 ID>`)로 가고, DLQ는 주소를 지워도 남는다. 서비스 이름을 주면 `dlq.<서비스>` 하나에 모인다.
- 세션 ID는 다시 쓰지 않는다. 앞 세션으로 보낸 늦은 메시지를 새 세션이 받을 수 있다.

### 구현별 보장

계약보다 강한 보장이다. 해당 구현을 쓸 때만 성립하므로 런타임과 핸들러는 기대지 않는다.

| 보장 | InMemory | LOCAL | Redis Streams | 확인하는 테스트 |
|---|---|---|---|---|
| 재시작 즉시 복구: 같은 소비자 이름으로 다시 만든 전송 객체가 주소와 그룹을 처음 읽을 때, 받아 두고 ack하지 못한 메시지를 `claim_idle`을 기다리지 않고 모두 돌려줄 때까지 그것부터 `max_count`씩 돌려준다 | 예 | 예 | 예 | `test_in_memory_transport.py`, `test_local_transport.py`, `test_redis_stream_transport.py` |
| DLQ에 한 번만: 같은 전달을 두 번 reject하거나, 넘겨받기·release 뒤에 reject해도 DLQ에 사본이 더 생기지 않는다 | 예 | 예 | 예 | `test_in_memory_transport.py`, `test_redis_stream_transport.py` |

LOCAL은 서버 프로세스 안의 `InMemoryStreamClient`가 명령을 처리하므로 InMemory와 같은 보장을 한다.

---

## LOCAL 전송 (같은 서버 안)

같은 서버 안의 프로세스끼리(Manager와 Worker, 한 작업 안의 모듈들) 쓰는 전송이다. `LocalBusServer`가 서버 프로세스 하나에 메모리 버스(`InMemoryStreamClient`)를 띄우고, 다른 프로세스는 multiprocessing proxy로 그 버스를 함께 쓴다. 외부 브로커 없이 Redis 전송과 같은 계약을 지키므로, 핸들러 코드를 바꾸지 않고 부품 팩토리만 바꿔 여러 서버로 옮길 수 있다.

기존 공유 큐(`MultiProcessManager`의 `pop_shared_queue`)와 같은 multiprocessing Manager 서버 방식이지만, 꺼낸 메시지를 지우지 않고 ack할 때까지 처리 중으로 남긴다. 그래서 처리하던 Worker가 죽어도 메시지를 잃지 않는다.

| | 기존 공유 큐 | LOCAL 전송 |
|---|---|---|
| 꺼낼 때 | 큐에서 빠진다 | 그룹의 처리 중 목록에 남는다 |
| 처리하던 Worker가 죽으면 | 메시지를 잃는다 | `claim_idle` 뒤 다른 Worker가 넘겨받고, 같은 이름으로 다시 뜨면 곧바로 돌려받는다 |
| 그룹, release, DLQ | 없다 | 전송 계약 그대로 |
| Worker 코드 | LOCAL 전용(`pop_shared_queue`) | Redis 전송과 같은 `ITransport` 코드 |

`MultiProcessManager`는 그대로 프로세스를 띄우고 내리는 데 쓰고, 프로세스끼리 주고받는 메시지만 LOCAL 버스로 보낸다. 지금은 `MultiProcessManager.append()`가 공유 큐를 넣으려고 `IQueueProcess`만 받으므로, 공유 큐를 쓰지 않아도 Worker는 `QueueProcess`를 상속한다.

```python
# normalizer.py: 자식 프로세스가 import할 수 있도록 프로세스 클래스는 별도 모듈에 둔다(process README)
import socket
from datetime import timedelta

from pydantic import BaseModel

from python_library.messaging.protocol import Address
from python_library.messaging.transport import ITransportInfoFactory, TransportFactory
from python_library.process.queue_process import QueueProcess


class NormalizeFile(BaseModel):
    path: str


class NormalizeWorker(QueueProcess):
    def __init__(self, info_factory: ITransportInfoFactory, slot: int) -> None:
        super().__init__()
        self._info_factory = info_factory  # 주소와 authkey만 들어 있어 자식 프로세스로 넘어간다
        self._consumer = f"normalizer/{socket.gethostname()}/{slot}"

    def action(self) -> None:
        # 연결은 자식 프로세스 안에서 만든다
        transport = TransportFactory(self._info_factory).create_transport(self._consumer)
        while not self.is_stop():
            for delivery in transport.receive(
                Address.command("normalizer"), "normalizer", max_count=1, timeout=timedelta(seconds=1)
            ):
                message = delivery.decode(NormalizeFile)
                ...  # 여기서 죽어도 claim_idle 뒤 다른 Worker가 가져간다
                transport.ack(delivery)
```

```python
# main.py
from normalizer import NormalizeFile, NormalizeWorker

from python_library.messaging.protocol import Address, E_MESSAGE_KIND, Envelope, Message
from python_library.messaging.transport import LocalBusServer, TransportFactory
from python_library.process.multi_process_manager import MultiProcessManager

if __name__ == "__main__":
    with LocalBusServer() as bus:  # 버스 서버 프로세스. with를 빠져나오면 내린다
        info_factory = bus.info_factory()

        manager = MultiProcessManager()
        manager.append(NormalizeWorker(info_factory, slot=0))
        manager.append(NormalizeWorker(info_factory, slot=1))
        manager.start()

        client = TransportFactory(info_factory).create_transport("main/host-a/0")
        envelope = Envelope.new("normalization.file", 1, E_MESSAGE_KIND.COMMAND, "main/host-a/0")
        client.send(Address.command("normalizer"), Message(envelope=envelope, payload=NormalizeFile(path="raw/a.pcap")))
        ...
        manager.shutdown()
```

여러 서버로 늘릴 때는 Worker를 그대로 두고 `info_factory`만 `RedisStreamTransportInfoFactory(RedisStreamClient.from_url(...))`로 바꾼다.

| 계약 | LOCAL에서 하는 일 |
|---|---|
| 버스 | 서버 프로세스 안의 `InMemoryStreamClient` 하나. 모든 접속이 같은 인스턴스를 쓴다 |
| 접속 | `multiprocessing.managers.BaseManager` proxy. 접속마다 서버 스레드가 하나씩 붙으므로 여러 프로세스가 동시에 기다려도 서로 막지 않는다 |
| 기다리기 | 서버 안에서 블로킹 대기한다. 새 메시지나 release로 깨어나며 넘겨받을 시점까지만 잔다. 클라이언트는 서버 대기를 `LocalStreamClient.MAX_SERVER_WAIT`(1초)씩 잘라 다시 부른다. 기다리던 Worker가 죽어도 서버의 대기는 멈추지 않으므로, 그사이 온 메시지가 죽은 소비자에게 가 `claim_idle` 뒤에야 다시 처리되는 구간을 1초로 줄이기 위해서다(Redis의 `CLAIM_CHECK_INTERVAL`과 같은 수준) |
| 넘겨받기 시각 | 서버 프로세스의 시계 하나로 잰다 |
| 길이 관리 | 모든 그룹이 처리를 마쳤고 `retention`(기본 1시간)보다 오래된 항목을 지운다. 규칙은 Redis와 같고(아래 "스트림 길이 관리"), receive가 읽은 뒤 주소마다 `TRIM_INTERVAL`(1분)에 한 번 실행한다. 더 이상 아무도 읽지 않는 주소(죽은 인스턴스의 inbox 등)도 자르도록 서버가 `LocalBusServer.SWEEP_INTERVAL`(1분)마다 모든 주소를 자른다. 바로 지우려면 `LocalStreamClient.trim(address)`를 부른다 |

- 메시지는 서버 프로세스 메모리에만 있다. 서버 프로세스가 죽거나 `shutdown()`하면 남은 메시지도 사라진다. Worker가 죽는 것은 견디지만 서버가 죽는 것은 견디지 못한다. 같은 서버 안의 통신이라 그 서버가 죽으면 Worker도 함께 죽는 범위로 본다.
- `LocalBusServer()`의 주소는 기본으로 플랫폼 기본 방식(Linux는 임시 유닉스 소켓)으로 정하고, authkey는 무작위로 만든다. 자식이 아닌 프로세스도 붙게 하려면 `LocalBusServer(address=..., authkey=...)`로 정해 두고 그 프로세스에서 `LocalTransportInfoFactory(address, authkey)`를 만든다. 이미 쓰는 주소면 `start()`가 `RuntimeError`를 던진다. 유닉스 소켓 경로를 정하면 서버가 사는 동안 `<경로>.lock` 파일을 잠가 두고, 잠금을 얻으면 그 경로에 남은 소켓 파일을 죽은 서버(SIGKILL, OOM)가 남긴 것으로 보고 지운 뒤 띄운다. 그래서 그 경로는 다른 프로그램과 함께 쓰지 않는다. 잠금 파일은 지우지 않고 남겨 둔다.
- `retention`은 처리가 끝난 메시지가 서버 프로세스 메모리에 남는 기간이다. 메모리를 덜 쓰도록 Redis(1일)보다 짧은 1시간을 기본값으로 둔다. 지우는 규칙이 Redis와 같으므로 처리를 기다리는 메시지, 그룹이 없는 주소의 메시지, DLQ는 지우지 않고 계속 쌓인다. DLQ는 운영자가 비운다. 주소와 그룹의 상태(마지막으로 전달한 ID 등)도 항목을 지운 뒤에 남으므로, 주소 이름이 계속 새로 생기면(인스턴스마다 다른 inbox) 그만큼 조금씩 늘어난다. 더 쓰지 않는 주소는 `delete_address()`로 상태까지 지운다.
- `start()`와 `shutdown()`은 `if __name__ == "__main__":` 아래에서 부른다. 서버 프로세스를 띄우므로 process README의 forkserver 규칙을 따른다. 부품 팩토리는 프로세스 속성으로 들고 시작해도 되고, 전송은 `action()` 안에서 만든다.
- 서버 프로세스는 부모 프로세스가 어떻게 끝나든 함께 내려간다. 부모가 정상 종료하면 daemon 프로세스 정리로, SIGKILL이나 OOM으로 죽으면 서버가 부모의 종료를 알아채고 `shutdown()`과 같은 정상 종료 절차를 밟는다. 그래서 고정 주소를 써도 부모를 다시 띄울 때 이미 쓰는 주소로 실패하지 않는다. Linux는 pidfd로 부모 프로세스 자체를 지켜본다. 그 밖의 OS는 multiprocessing의 부모 sentinel만 보므로, 부모가 시작 방식 `fork`로 띄운 자식이 살아 있으면 그 자식이 모두 끝날 때까지 알아채지 못한다. 부모와 서버가 함께 SIGTERM을 받아도(systemd 정지 등) 첫 신호로만 종료하므로 정리를 건너뛰지 않는다. 서버 프로세스가 daemon이라 daemon 프로세스 안에서는 `LocalBusServer`를 시작할 수 없다(multiprocessing 제약).
- 서버가 내려간 뒤 전송을 쓰거나 부품 팩토리로 클라이언트를 만들면 `ConnectionError`를 던진다. 같은 주소와 authkey로 서버를 다시 띄우면 이미 만든 전송은 스레드마다 처음 한 번 `ConnectionError`를 던지고, 그 뒤 호출부터 새 서버에 다시 접속해 그대로 쓸 수 있다. 예전 서버에 있던 메시지는 사라졌다. 클라이언트는 서버 버스의 참조 수를 줄이지 않는다. 다시 띄운 서버의 버스 id가 예전과 같게 나올 수 있어서, 예전 클라이언트가 사라질 때 새 서버의 버스를 지우는 일을 막기 위해서다.
- 터미널의 Ctrl+C는 서버 프로세스가 무시한다. 부모가 받아 `shutdown()`으로 내린다(`with`를 쓰면 자동). `shutdown()`은 SIGTERM으로 서버를 정상 종료시켜 유닉스 소켓 파일과 임시 폴더를 지운다. `start()`가 서버를 기다리는 중에 끊기면 서버 프로세스를 내리고 예외를 다시 던진다. 전송 호출이 Ctrl+C 등으로 응답을 받기 전에 끊기면 그 스레드의 연결을 버리고 다음 호출에서 새로 접속한다. 남은 응답을 다음 호출이 받지 않게 하기 위해서다.

### 테스트

LOCAL은 외부 브로커가 없어 항상 돈다. 계약 테스트 전체(`harness`의 `local`)와 LOCAL 구현별 테스트(`test_local_transport.py`: 다른 프로세스가 보낸 메시지로 깨어나기, Worker 프로세스 kill -9 뒤 넘겨받기와 재시작 즉시 복구, 기다리던 Worker가 죽은 뒤 보낸 메시지를 다른 Worker가 곧바로 받기, 끊긴 호출의 응답이 다음 호출로 새지 않기, 서버를 내린 뒤의 `ConnectionError`, 이미 쓰는 주소, 서버의 retention과 모든 주소 정리, 부모가 SIGKILL되면 서버도 내려가기(부모가 fork로 띄운 자식이 남아 있어도), 죽은 서버가 남긴 소켓 파일 위에 다시 띄우기, 고정 주소를 쓰는 서버가 살아 있으면 시작 실패, 시작을 기다리다 끊기면 서버를 남기지 않기, 같은 주소로 다시 띄운 서버에 다시 접속하기, 예전 서버의 클라이언트가 사라져도 새 클라이언트가 그대로 동작하기)가 forkserver로 띄운 프로세스에서 돈다. 테스트마다 서버 프로세스를 새로 띄우고 끝나면 내린다. 길이 관리 규칙은 가짜 시계를 넣은 `InMemoryStreamClient`로 확인한다(`test_in_memory_transport.py`).

---

## Redis Streams 전송

Redis 6.2·Valkey 7.2 이상에서 동작한다. 단일 서버만 지원하고 클러스터와 Sentinel은 아직 지원하지 않는다.
메모리 버스로 만든 코드에서 부품 팩토리만 바꾸면 Redis에서 동작한다.

```python
from python_library.messaging.transport import (
    RedisStreamClient,
    RedisStreamTransportInfoFactory,
    TransportFactory,
)

client = RedisStreamClient.from_url("redis://localhost:6379/0", key_prefix="myapp:")
factory = TransportFactory(RedisStreamTransportInfoFactory(client))
worker = factory.create_transport("normalizer/host-b/0")
...
client.close()
```

`RedisStreamClient(redis)`로 직접 만든 redis-py 클라이언트를 넘겨도 된다. 이때 클라이언트는 `decode_responses=True`, `protocol=2`로 만들어야 한다(redis-py 8은 `protocol`을 주지 않으면 RESP3로 붙는다). 블로킹 읽기가 최대 `RedisStreamClient.CLAIM_CHECK_INTERVAL`(1초)까지 기다리고 네트워크 왕복이 더해지므로 `socket_timeout`을 두면 그 두 배 이상이어야 한다. 조건을 어기면 `ValueError`를 던진다. redis-py 8의 `legacy_responses`를 끄면 응답 형태가 바뀌므로 이것도 거부한다. `from_url`은 URL 쿼리와 인자에 무엇이 있든 `decode_responses`와 `protocol`을 알아서 맞추고 `legacy_responses`는 무시한다. `unix:///경로` 소켓 URL도 받는다. `close()`는 `from_url`로 만든 클라이언트만 닫으므로, 직접 넘긴 클라이언트는 만든 쪽이 닫는다. 생성자와 `from_url`은 처리가 끝난 메시지를 남길 기간 `retention`(기본 1일)을 받는다(아래 "스트림 길이 관리").

| 계약 | Redis에서 하는 일 |
|---|---|
| 주소 | `key_prefix` + 주소 이름을 스트림 키로 쓴다 |
| 그룹 | 소비자 그룹. 처음 읽을 때 `XGROUP CREATE ... 0 MKSTREAM`으로 만든다. 그룹 없이 읽으면(`None`) `__ungrouped__` 그룹을 쓴다 |
| 새 메시지 | `XREADGROUP ... >`. 기다릴 때는 `BLOCK`으로 읽되, 새 항목에만 깨어나므로 `min(claim_idle, 1초)`마다 넘겨받을 메시지를 확인한다 |
| 재시작 복구 | 전송 객체가 주소·그룹을 처음 읽을 때 `XREADGROUP ... 0`으로 이 소비자의 PEL을 다시 읽는다 |
| 넘겨받기 | 두 가지로 나눠 찾아 `XCLAIM ... RETRYCOUNT`로 넘겨받는다. release한 항목은 receive마다 `__released__` 소비자의 PEL만 `XPENDING`으로 조회해 곧바로 넘겨받는다. `claim_idle`이 지난 항목은 PEL 전체를 `CLAIM_SCAN_COUNT`(100)건씩 훑어 찾는데, 이 훑기는 클라이언트 하나에서 주소·그룹마다 `min(claim_idle, 1초)`에 한 번만 시작한다. 그래서 PEL이 커도 receive를 자주 부르는 비용이 늘지 않는 대신, 넘겨받기가 `claim_idle`보다 최대 한 주기 늦을 수 있다. 훑기는 넘겨받을 항목을 찾을 때까지 이어 가고, 찾은 곳에서 멈추면 다음 receive가 곧바로 그 뒤부터 이어 훑는다. 새 항목은 그다음에 읽는다. `XAUTOCLAIM`은 6.2에서 한 번에 훑는 양에 한도가 없고 지워진 항목을 PEL에 남기므로 쓰지 않는다. 지워진 항목은 `XRANGE`로 확인해 ack한다 |
| `attempt` | 전달 횟수(`XPENDING`의 delivery count) |
| `touch()` | `XCLAIM ... JUSTID`. 소유자는 바꾸지 않는다. 처리 중에 항목이 지워졌으면 `False`를 돌려준다 |
| `release()` | `XCLAIM ... TIME 0 JUSTID`로 `__released__` 소비자에게 넘겨 곧바로 넘겨받을 수 있게 한다. 다음 receive가 받고, 이미 기다리고 있는 receive는 다음 확인 때(최대 `min(claim_idle, 1초)` 뒤) 받는다. 다시 발행하지 않으므로 다른 그룹에는 영향이 없다 |
| `reject()`, DLQ 이동 | DLQ 스트림에 `XADD`하고 원본은 `XACK`. 두 명령을 스크립트 하나로 실행하므로 DLQ에 한 번만 들어간다 |
| `delete_address()` | 스트림 키를 `UNLINK`한다. 그룹과 PEL도 키에 들어 있어 함께 사라진다. 마지막 ID도 사라지므로, 같은 밀리초에 다시 보내거나 서버 시계가 뒤로 가면 지우기 전과 같은 항목 ID가 나올 수 있다. 주소를 다시 쓸 때는 이전 전달의 처리를 먼저 끝낸다 |
| 스트림 길이 | 모든 그룹이 처리를 마친 지점과 `retention` 이전 시각 중 앞선 쪽을 구해 `XTRIM ... MINID`로 그 앞을 자른다. receive가 읽은 뒤 주소마다 `TRIM_INTERVAL`(1분)에 한 번 실행한다 |

- `touch()`, `release()`, `reject()`는 전달 횟수가 받은 때와 같고 release하지 않았을 때만 반영한다. 확인과 변경은 스크립트 하나로 실행하므로 그 사이에 다른 소비자가 넘겨받지 못한다.
- 블로킹 읽기 중에 스트림이나 그룹이 지워지면(7.0은 `UNBLOCKED`, 그 밖에는 `NOGROUP`으로 알린다) 그룹을 다시 만들고 계속 읽는다.
- 스트림은 남고 그룹만 지워지면(`XGROUP DESTROY`) 다음에 읽을 때 새 그룹으로 보고 스트림에 남은 항목을 처음부터 다시 받는다. 처리가 끝난 항목도 `retention` 동안은 남아 있으므로 이미 처리한 메시지가 다시 오며, 받는 쪽은 봉투의 `id`로 중복을 거른다. 그룹을 지우기 전에 받은 전달은 전달 횟수만 맞으면 다시 전달된 같은 메시지로 보므로, 그 전달로 `touch()`, `release()`, `reject()`를 하면 지금 그 메시지를 처리하는 다른 소비자의 전달에 반영될 수 있다. 그룹을 지울 때는 소비자를 먼저 멈춘다.
- `XINFO CONSUMERS`에 `__released__` 소비자가 보이는 것은 정상이다.
- 6.2 이후 명령만 쓰고 8.x 기능(`XTRIM ... ACKED`, `XREADGROUP ... CLAIM`)은 쓰지 않는다.

### 스트림 길이 관리

처리가 끝난 메시지는 지우고, 디버깅용으로 최근 `retention`(기본 1일)만 남긴다. 버스의 메모리에는 처리를 기다리는 메시지만 남게 하기 위해서다.

- 그룹마다 ack하지 않은 가장 오래된 항목(없으면 마지막으로 전달한 항목의 다음)을 기준점으로 삼고, 모든 그룹의 기준점과 `서버 시각 - retention` 중 가장 앞선 ID를 `XTRIM ... MINID`에 넘긴다. 한 그룹이라도 ack하지 않았거나 아직 전달받지 않은 항목과 그 뒤의 항목은 남는다. release한 항목도 ack 전이므로 남는다.
- 기준점 계산과 `XTRIM`은 스크립트 하나로 실행한다. 그 사이에 그룹이 새로 생겨도 그 그룹이 받을 항목을 지우지 않는다.
- 시각은 Redis 서버 시계로 잰다. 항목 ID의 밀리초도 서버가 정하므로 클라이언트 시계가 어긋나도 보존 기간이 맞다.
- 그룹이 하나도 없는 주소는 지우지 않는다. 서비스가 처음 뜨기 전에 보낸 COMMAND를 잃지 않기 위해서다. 그래서 아무도 구독하지 않는 주소는 계속 쌓인다.
- DLQ 주소(`dlq.`)는 지우지 않는다. DLQ를 읽은 그룹이 ack해도 원본은 저장소에서 직접 조회해야 하므로 운영자가 정리한다.
- 새로 생긴 그룹은 남아 있는 항목부터 받는다. 이미 지워진 메시지는 받지 못한다.
- receive가 읽은 뒤에 주소마다 `TRIM_INTERVAL`(1분)에 한 번 자동으로 실행한다. 읽기 전에 자르면 그룹을 지운 뒤 다시 읽을 때 그 그룹이 기준점에 들지 못해, 다시 받아야 할 항목이 지워지기 때문이다. 바로 지우려면 `client.trim(address)`를 부른다(지운 항목 수를 돌려준다).
- 자동 실행이 실패하면(`XTRIM` 권한이 없는 ACL 계정, 연결 오류 등) 경고 로그만 남기고 받은 메시지는 그대로 돌려준다. 받은 메시지는 이미 이 소비자에게 전달된 상태라, 여기서 오류를 던지면 `claim_idle`이 지날 때까지 아무도 처리하지 못하기 때문이다.
- `XTRIM ... ACKED`(Redis 8.2)는 이 일을 한 번에 하지만 지원 하한에 없어 쓰지 않는다.

### 테스트

`REDIS_URL`을 주면 계약 테스트 전체와 Redis 구현별 테스트(넘겨받을 메시지로 깨어나기, kill -9 뒤 복구, 처리 중 지워진 항목, 긴 PEL 뒤의 넘겨받기, PEL 다시 훑지 않기, 블로킹 중 스트림 삭제, 재시작 즉시 복구, DLQ에 한 번만, 스트림 길이 관리)가 Redis에서도 돈다. 없으면 skip한다. 테스트마다 `python-library-test:<uuid>:`로 시작하는 키만 쓰고 끝나면 지운다.

```bash
$ docker run -d --rm -p 6379:6379 redis:6.2-alpine
$ REDIS_URL=redis://localhost:6379/0 uv run pytest tests/test_messaging
```

---

## 상태 저장소

중복 제거 기록, 세션의 주인 기록, 멤버십 하트비트, 포트 예약처럼 TTL이 있는 짧은 상태를 두는 곳이다. 전송과 따로 둔다. 제품 코드는 `IStateStore`만 받고 redis 클라이언트를 직접 쓰지 않으므로, 테스트에서는 `InMemoryStateStore`로 바꾼다.

```python
from datetime import timedelta

from python_library.messaging.store import RedisStateStore

store = RedisStateStore.from_url("redis://localhost:6379/0", key_prefix="myapp:")
if store.put_if_absent(f"seen:{envelope.id}", b"1", timedelta(hours=1)):
    ...  # 처음 받은 메시지
store.put("heartbeat:normalizer/host-b/0", b"alive", timedelta(seconds=15))
members = store.scan("heartbeat:")  # {"heartbeat:normalizer/host-b/0": b"alive"}
store.close()
```

`put_if_absent`로 잡은 예약은 값에 주인을 적어 두고, 풀거나 연장할 때 `delete_if_equals`·`refresh_if_equals`로 주인을 확인한다. `delete`와 `put`은 TTL이 지나 다른 쪽이 다시 잡은 키도 지우거나 덮어쓴다.

```python
owner = b"normalizer/host-b/0"
if store.put_if_absent("port:8000", owner, timedelta(seconds=30)):
    try:
        for chunk in chunks:  # TTL보다 오래 걸리는 작업
            ...
            if not store.refresh_if_equals("port:8000", owner, timedelta(seconds=30)):
                raise RuntimeError("예약을 잃었다")  # 만료되어 다른 쪽이 잡았거나 지워졌다
    finally:
        store.delete_if_equals("port:8000", owner)  # 내 예약일 때만 푼다
```

주인 값은 프로세스마다 다르게 둔다(인스턴스 이름, UUID 등). 같은 값을 쓰는 두 쪽은 서로의 예약을 풀 수 있다. 연장 주기는 TTL보다 충분히 짧게 둔다.

### 계약

`tests/test_messaging/test_state_store_contract.py`가 두 구현에서 같은 동작을 확인한다.

- 값은 `bytes`이고 모든 키에 TTL이 있다. TTL이 지난 키는 `get`과 `scan`에서 보이지 않는다.
- `ttl`이 0 이하면 `ValueError`를 던진다. 밀리초 단위로 올림하므로 키는 `ttl`보다 일찍 사라지지 않는다.
- `put`은 값과 TTL을 모두 바꾼다.
- `put_if_absent`는 살아 있는 키가 있으면 값과 TTL을 바꾸지 않고 `False`를 돌려준다. 키가 없거나 만료됐으면 쓰고 `True`를 돌려준다.
- `delete`는 없는 키여도 오류가 나지 않는다.
- `scan(prefix)`는 `prefix`로 시작하는 살아 있는 키와 값을 `dict`로 돌려준다. `prefix`는 문자열 그대로 비교한다(glob 특수문자도 그대로).
- `scan`은 한순간의 스냅숏이 아니다. 훑는 사이에 만료되거나 추가된 키는 빠지거나 들어갈 수 있다.
- `delete_if_equals(key, value)`는 살아 있는 키의 값이 `value`와 같을 때만 지우고 `True`를 돌려준다. 다르거나 없거나 만료됐으면 아무것도 바꾸지 않고 `False`를 돌려준다.
- `refresh_if_equals(key, value, ttl)`는 살아 있는 키의 값이 `value`와 같을 때만 TTL을 `ttl`로 바꾸고(늘리거나 줄인다) `True`를 돌려준다. 다르거나 없거나 만료됐으면 아무것도 바꾸지 않고 `False`를 돌려준다. 만료된 키를 되살리지 않는다. `ttl` 규칙은 `put`과 같다.

### Redis 구현

| 계약 | Redis에서 하는 일 |
|---|---|
| 키 | `key_prefix` + 키. `scan`이 돌려주는 키에는 `key_prefix`가 없다 |
| `put` | `SET key value PX <ms>` |
| `put_if_absent` | `SET key value NX PX <ms>` |
| `get`, `delete` | `GET`, `DEL` |
| `delete_if_equals` | Lua 스크립트 하나로 `GET`해서 값이 같으면 `DEL` |
| `refresh_if_equals` | Lua 스크립트 하나로 `GET`해서 값이 같으면 `PEXPIRE key <ms>` |
| `scan` | `SCAN ... MATCH <prefix>* COUNT 1000`으로 키를 찾고 찾은 키마다 `MGET`으로 값을 읽는다. `key_prefix`와 `prefix`를 클라이언트의 `encoding`으로 인코딩한 뒤 glob 특수문자 바이트(`*`, `?`, `[`, `]`, `\`)를 이스케이프한다. 여러 바이트 인코딩(shift_jis 등)에서 문자의 뒷 바이트가 특수문자와 같아도 그대로 비교된다. `SCAN`과 `MGET` 사이에 사라진 키는 빼고 돌려준다. 키는 클라이언트의 `encoding`과 `encoding_errors`(쓸 때와 같은 설정)로 되돌린다. 되돌린 키를 다시 인코딩해 같은 바이트가 되지 않는 키(같은 접두사 아래 다른 프로그램이 쓴 바이너리 키 등)는 건너뛰고, 되돌린 문자열이 `key_prefix` + `prefix`로 시작하는 키만 돌려준다 |

- `RedisStateStore(redis)`로 직접 만든 redis-py 클라이언트를 넘겨도 된다. 이때 클라이언트는 `decode_responses=False`(기본값)여야 하고, 아니면 `ValueError`를 던진다. `from_url`은 URL 쿼리와 인자에 무엇이 있든 `decode_responses`를 `False`로 맞춘다. `unix:///경로` 소켓 URL도 받는다.
- `close()`는 `from_url`로 만든 클라이언트만 닫는다. 직접 넘긴 클라이언트는 만든 쪽이 닫는다.
- `SCAN`은 `MATCH`와 상관없이 키 공간 전체를 훑는다. 같은 DB에 키가 많으면 `scan` 한 번이 그만큼 오래 걸리므로 자주 부르는 용도에는 쓰지 않는다.
- Redis 6.2·Valkey 7.2 이상, 단일 서버에서 동작한다. 클러스터에서는 `SCAN`이 노드 하나만 훑으므로 지원하지 않는다.

### 테스트

`REDIS_URL`을 주면 계약 테스트와 Redis 구현별 테스트(`test_redis_state_store.py`: `key_prefix` 분리, `from_url`의 응답 형식, `decode_responses` 거부, 키 인코딩과 디코딩되지 않는 키 건너뛰기, 여러 바이트 인코딩의 glob 이스케이프)가 Redis에서도 돈다. 없으면 skip한다. 메모리 하네스는 가짜 시계로 TTL을 넘기고, Redis 하네스는 짧은 TTL(300ms)을 두고 실제로 기다린다.

새 구현을 추가하면 `tests/test_messaging/conftest.py`의 `state_store_harness` 픽스처 params에 준비 코드를 넣어 `StateStoreHarness`(`store`, 만료 확인용 `short_ttl`, TTL을 지나게 하는 `pass_ttl`, 남은 데이터를 지우는 `close`)를 채운다.

---

## StreamCodec

- 봉투 필드는 문자열 필드로 하나씩, 페이로드는 `payload` 필드 하나에 JSON으로 담는다. 값이 없는 필드는 담지 않는다.
- 필드를 이름으로 읽고 모르는 필드는 버린다. 봉투에 필드를 추가해도 구버전이 새 메시지를 읽는다.
- 새 필드와 달리 `kind`에 새 값을 추가하면 구버전은 그 메시지를 읽지 못하고 DLQ로 옮긴다. 그래서 `kind` 추가는 호환이 깨지는 변경으로 보고 봉투의 `specversion`을 올린다.
- 받는 쪽은 자기가 아는 `specversion`(`Envelope.SPEC_VERSION`)보다 높은 메시지와 페이로드가 JSON이 아닌 메시지를 읽지 않는다. 호환이 깨지는 변경을 구버전이 잘못 해석하는 대신 DLQ로 보내기 위해서다. 보내는 쪽도 `content_type`이 JSON이 아닌 메시지는 인코딩하지 않는다.
- 페이로드는 round trip 모드로 쓰므로 `Json[T]` 필드와 `computed_field`도 다시 읽힌다.
- 페이로드는 alias가 있으면 alias로 쓰고, 읽을 때는 alias와 필드 이름을 모두 받는다. 모델이 `validate_by_alias=False`여도 읽힌다.
- 페이로드 모델의 필드 이름을 바꿀 때는 `alias=`를 쓴다. `encode()`는 보내는 메시지마다 쓴 페이로드를 같은 모델로 다시 읽어 보고, 읽지 못하면 `ValueError`를 던진다. `serialization_alias`만 따로 쓴 모델이 여기에 걸린다.
- 다시 읽히더라도 값이 바뀌는 필드는 페이로드 모델에 쓰지 않는다. `SecretStr`은 가려진 값(`**********`)으로, `exclude=True` 필드는 기본값으로 전달된다. 값이 같은지는 확인하지 않는다. private 상태, 추가 필드, 사용자 정의 타입처럼 같음을 일반적으로 판단할 수 없는 경우가 많기 때문이다.
- pydantic 기본 설정은 NaN과 inf를 `null`로 쓴다. 그래서 `float` 필드에 NaN이 들어 있으면 `encode()`가 `ValueError`를 던지고, `float | None` 필드는 오류 없이 `None`으로 전달된다. NaN과 inf를 보내려면 페이로드 모델에 `ser_json_inf_nan="constants"`를 둔다.
- 전송은 메시지 유형별 페이로드 타입을 모른다. 그래서 `Delivery`는 받은 필드를 그대로 들고 있고, 받는 쪽이 봉투의 `type`과 `version`으로 타입을 찾아 `decode()`한다.

---

## 새 백엔드 추가 방법

1. `transport/<백엔드>/`에 `IStreamClient` 구현과, 그 클라이언트를 돌려주는 `ITransportInfoFactory` 구현을 추가한다. 클라이언트를 전송 객체 여러 개가 함께 쓸 수 있으면 부품 팩토리가 하나를 돌려주고, 아니면 부를 때마다 새로 만든다. 계약 규칙은 `StreamTransport`가 지키므로 클라이언트는 브로커 명령만 담는다.
2. `tests/test_messaging/conftest.py`의 `harness` 픽스처 params에 새 백엔드의 준비 코드를 추가한다. 준비 코드는 `TransportHarness`를 채운다.
   - `make`: 소비자 이름으로 전송을 만든다. 새 부품 팩토리를 넘긴 `TransportFactory`로 만든다.
   - `make`는 `claim_idle`과 `max_deliveries`를 선택 인자로 받는다. 이 값을 바꿔야 하는 계약 테스트가 쓴다.
   - `pass_claim_idle`: `claim_idle`이 지난 상태로 만든다.
   - `send_raw`, `read_raw`: 코덱을 거치지 않고 필드를 그대로 쓰고 읽는다. 깨진 메시지와 모르는 필드를 확인할 때 쓴다.
   - `close`: 테스트가 끝나면 남은 데이터를 지운다. 모든 테스트가 같은 주소를 쓰므로 외부 브로커를 쓰는 구현은 반드시 비운다.

   외부 브로커와 LOCAL 버스는 가짜 시계를 쓸 수 없으므로 Redis·LOCAL 하네스처럼 짧은 `claim_idle`(300ms)을 기본값으로 두고 `pass_claim_idle`에서 실제로 기다린다.

   이렇게 하면 계약 테스트 전체가 새 구현에 대해서도 돈다.
