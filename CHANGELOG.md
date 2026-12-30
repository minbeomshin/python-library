# CHANGELOG

버전은 [Semantic Versioning](https://semver.org/lang/ko/)을 따른다. 영역(패키지)별로 나눠 적고, 하위 호환되지 않는 변경은 옮겨 가는 방법을 함께 적는다.
번호는 GitHub Issue 번호다.

## Unreleased

### 하위 호환되지 않는 변경

#### messaging: LOCAL 전송과 메모리 구현 제거 (#121)

쓰는 제품이 없어 `LocalBusServer`, `LocalStreamClient`, `LocalTransportInfoFactory`와 테스트용 `InMemoryStreamClient`, `InMemoryTransportInfoFactory`, `InMemoryStateStore`를 없앴다. 전송은 Redis Streams, 상태 저장소는 `RedisStateStore`만 남는다.

| 4.1.0 | 이후 |
|---|---|
| 같은 앱 안의 프로세스끼리 LOCAL 버스로 주고받기 | `QueueProcessManager`의 공유 큐. 꺼낸 메시지는 처리 중 죽으면 사라진다 |
| 처리 중 죽어도 다시 전달돼야 하는 작업 | Redis Streams 전송(`RedisStreamTransportInfoFactory`) |
| 테스트에서 `InMemoryTransportInfoFactory`, `InMemoryStateStore` | 로컬 Redis에 접속한 `RedisStreamTransportInfoFactory`, `RedisStateStore` |

### 변경

- messaging: `REDIS_URL`이 없으면 Redis가 필요한 messaging 테스트를 건너뛰지 않고 실패로 처리한다 (#121)

## 4.1.0 - 2026-12-28

하위 호환되지 않는 변경이 있지만, 쓰는 제품이 작성자의 것뿐이라 MAJOR 대신 MINOR로 올린다.

### 하위 호환되지 않는 변경

#### process: 공유 큐를 `QueueProcessManager[T]`로 분리 (#110)

`MultiProcessManager`는 프로세스를 시작하고 정지하는 일만 하고, 타입 인자와 공유 큐 메서드를 없앴다. 공유 큐는 하위 클래스 `QueueProcessManager[T]`가 맡으며 메서드 이름과 시그니처는 그대로다.

| 4.0.0 | 4.1.0 |
|---|---|
| 공유 큐를 쓰는 `MultiProcessManager[T]` | `QueueProcessManager[T]` (`python_library.process.queue_process_manager`) |
| 공유 큐를 쓰지 않지만 `append()`하려고 `QueueProcess`를 상속한 프로세스 | `abProcess`를 상속하고 `MultiProcessManager`에 넣는다 |

`MultiProcessManager.append()`에 `QueueProcess`를 넣으면 `TypeError`가 난다. `MultiProcessManager`는 이제 `multiprocessing.Manager()` 서버 프로세스를 띄우지 않는다.

#### thread: 공유 큐를 `QueueThreadManager[T]`로 분리 (#112)

`MultiThreadManager`는 스레드를 시작하고 정지하는 일만 하고, 타입 인자와 공유 큐 메서드를 없앴다. 공유 큐는 하위 클래스 `QueueThreadManager[T]`가 맡으며 메서드 이름과 시그니처는 그대로다. 두 매니저 모두 공유 큐를 쓰지 않는 `abThread`도 받는다.

| 4.0.0 | 4.1.0 |
|---|---|
| 공유 큐를 쓰는 `MultiThreadManager[T]` | `QueueThreadManager[T]` (`python_library.thread.queue_thread_manager`) |
| 공유 큐를 쓰지 않지만 `append()`하려고 `QueueThread`를 상속한 스레드 | `abThread`를 상속하고 `MultiThreadManager`에 넣는다 |

`MultiThreadManager.append()`에 `QueueThread`를 넣으면 `TypeError`가 난다. 매니저는 더 이상 `QueueThread`가 아니므로, 다른 매니저에 넣어도 상위 매니저의 공유 큐를 받지 않고 `set_shared_job_queue()`·`set_shared_queue()`도 없다.

#### process: 매니저가 하위 프로세스를 항상 감시 (#108)

감시 스레드가 하위 프로세스의 종료 상태를 0.1초마다 읽는다. 그래서 다음이 바뀐다.

| 4.0.0 | 4.1.0 |
|---|---|
| `start()` 뒤나 매니저의 `action()` 안에서 `append()` | `RuntimeError`. `start()` 전에 모두 넣는다 |
| `multiprocessing.Process`가 아닌 `IProcess` 구현 | `start()`가 `TypeError`를 던진다. `abProcess`를 상속한다 |
| 매니저의 `action()`에서 하위 프로세스의 `is_alive()`·`is_running()`·`exitcode`·`join()` 사용 | 정상 종료가 255로 읽힐 수 있으므로 쓰지 않는다. `manager.join()`으로 기다린다 |
| `start()`가 실패한 매니저를 다시 `start()` | `RuntimeError`. `shutdown()`하고 새로 만든다 |
| fork·spawn에서 `SIGCHLD`를 무시하거나 `os.waitpid(-1, ...)`로 자식을 먼저 거두는 프로그램 | 종료 상태를 읽지 못해 `manager.join()`이 끝나지 않는다. 매니저를 쓰는 동안에는 둘 다 하지 않는다 |

#### messaging: `ITransport`와 `IStreamClient`에 `delete_address()` 추가 (#107)

추상 메서드이므로 두 인터페이스를 직접 구현한 클래스는 `delete_address()`도 구현해야 한다. 라이브러리의 전송을 쓰기만 하면 고칠 것이 없다.

### 추가

- messaging: 세션을 맡은 인스턴스만 읽는 주소 `Address.session()`과, 주소의 메시지와 그룹 상태를 지우는 `delete_address()` (#107). 쓰는 순서는 `src/python_library/messaging/README.md`의 "세션 주소"에 있다
- process: `on_abnormal_exit()`를 오버라이드하면 하위 프로세스의 비정상 종료를 이름과 `exitcode`로 알린다 (#108)
- thread: `action()`이 끝난 뒤 일정 시간을 쉬고 반복하는 `abFixedDelayThreading`과, 정해진 시각마다 반복하는 `abFixedRateThreading`을 추가했다. 기다리는 중에 `stop()`을 부르면 바로 끝난다 (#114)

### 변경

- process: `action()` 예외로 매니저 스레드가 먼저 끝나도 `shutdown()`이 남은 하위 프로세스를 기다리고, 끝나지 않으면 terminate한다 (#108)
- process: 하위 프로세스의 `start()`가 프로세스를 띄운 뒤 예외를 내도 `shutdown()`이 그 프로세스를 정리한다 (#116)
- process: 이미 시작한 프로세스를 넣고 매니저를 `start()`하면, 앞의 프로세스를 시작한 뒤 `AssertionError`를 내는 대신 아무것도 시작하지 않고 `RuntimeError`를 던진다 (#116)
- messaging: `LocalBusServer`가 모든 주소를 자르는 첫 정리를 시작 1분 뒤가 아니라 시작 직후에 한다 (#114)

## 4.0.0 - 2026-12-22

v3.2.0 이후의 변경이다. 3.3.0과 3.4.0은 `pyproject.toml`에서만 올렸고 태그로 배포하지 않았으므로 이 버전에 함께 적는다.

### 하위 호환되지 않는 변경

#### state: `StateMachine`·`abState`·`Transition` 구조로 재구성 (#88)

`StateComponent`, `StateManager`, `StateMap`을 지우고 `StateMachine` 하나로 합쳤다. 상태는 owner와 machine을 필드로 들지 않고, 훅이 owner를 인자로 받아 다음 상태를 `Transition`으로 반환한다.

| 3.x | 4.0.0 |
|---|---|
| `StateComponent(owner, StateMap({id: State(state_map, id), ...}), init_state_id)` | `StateMachine(owner, states={id: State, ...}, initial=id)`. 상태 객체 대신 factory(보통 상태 클래스)를 넘기고, machine마다 새로 만든다 |
| `component.change_state(id, dto)` | `machine.request(id, dto)`, 또는 훅에서 `Transition(id, dto)` 반환 |
| 프레임마다 `on_change_state()` → `on_proc_every_frame()` | `machine.tick()` 한 번 (예약 적용 → `on_proc_every_frame`) |
| `abState.on_enter(self)`, `self.state_param_dto`, `self.owner` | `on_enter(self, owner, dto)`. dto는 받는 상태가 `isinstance`로 확인한다 |
| `abState.on_leave(self)` | `on_leave(self, owner)`. 안에서 전환을 요청하면 `RuntimeError` |
| `abState.on_proc_every_frame(self)` | `on_proc_every_frame(self, owner) -> Transition \| None` (추상 메서드) |
| `on_proc_once()` | 없앴다. `on_enter`에서 처리한다 |
| `get_current_state_id()` | `machine.current_id`. 첫 `tick()` 전에는 `None` |

동작도 바뀌었다.

- 초기 상태의 `on_enter`는 생성자가 아니라 첫 `tick()`에서 불린다. owner 생성자 안에서 machine을 만들어도 owner가 다 만들어진 뒤에 진입한다.
- 등록되지 않은 id로 전환하면 그 자리에서 `ValueError`가 나고 현재 상태는 바뀌지 않는다.
- `on_enter`에서 예약한 전환이 사라지던 문제, `on_proc_once`가 두 번 불리던 문제, `StateMap`을 공유하면 owner가 덮어써지던 문제를 고쳤다.

자세한 규칙과 예시는 `src/python_library/state/README.md`에 있다.

#### messaging: 전송을 `StreamTransport`와 브로커별 `IStreamClient`로 재편 (#87, #85)

`InMemoryTransport`의 계약 규칙을 `StreamTransport`로 옮기고, 브로커 명령은 `IStreamClient`로 나눴다. 전송은 부품 팩토리(`ITransportInfoFactory`)와 조립 팩토리(`TransportFactory`)로 만든다.

| 3.x | 4.0.0 |
|---|---|
| `InMemoryBroker()` | `InMemoryStreamClient()` (`InMemoryTransportInfoFactory`가 하나를 만들어 함께 쓴다) |
| `InMemoryTransport(broker, consumer, claim_idle, max_deliveries)` | `TransportFactory(InMemoryTransportInfoFactory(), claim_idle, max_deliveries).create_transport(consumer)` |

전송 계약(`ITransport`)도 브로커에 맞춰 완화했다(#85).

- 재시작 복구는 "늦어도 `claim_idle` 뒤 같은 그룹에 다시 전달"이다. 즉시 복구는 구현별 보장이다.
- `reject()`의 DLQ 이동은 최소 한 번이다. DLQ에 사본이 남을 수 있으므로 DLQ를 읽는 쪽도 봉투의 `id`로 중복을 거른다.
- `ack`·`touch`·`release`·`reject`는 `Delivery`를 받은 전송 객체로 부른다.

구현별 보장은 `src/python_library/messaging/README.md`의 "구현별 보장" 표에 있다.

### 추가

#### messaging

- Redis Streams 전송: `RedisStreamClient`, `RedisStreamTransportInfoFactory` (#74). 지원 하한은 Redis 6.2·Valkey 7.2
- Redis 스트림 길이 관리: 모든 그룹이 처리를 마쳤고 `retention`(기본 1일)보다 오래된 항목을 지운다 (#95)
- 상태 저장소 `IStateStore`와 `InMemoryStateStore`, `RedisStateStore`: TTL이 있는 키-값 상태 (#97)
- `IStateStore.delete_if_equals()`, `refresh_if_equals()`: 소유자를 확인한 뒤 삭제·연장 (#100)
- 같은 서버 안의 프로세스끼리 쓰는 LOCAL 전송: `LocalBusServer`, `LocalStreamClient`, `LocalTransportInfoFactory` (#103)
- `InMemoryStreamClient`의 `retention`, `trim()`, `trim_all()` (#103). 기본값 `None`은 지금처럼 지우지 않는다
- `messaging` extra에 `redis>=6.2` 의존성 추가

#### singleton

- `Singleton.reset()`: 테스트에서 인스턴스를 지운다 (#77)

### 수정

- process: `MultiProcessManager.start()`가 하위 프로세스 시작 실패를 호출한 쪽으로 던진다 (#64)
- process: `MultiProcessManager.shutdown()`이 하위 프로세스와 Manager 서버 프로세스를 내린다 (#68)
- singleton: `Singleton.instance()`를 처음 동시에 불러도 인스턴스를 하나만 만든다 (#79)
- storage: S3 `get_file_list()`·`is_exists()` 조회 버그 (#77)
- configure: `set_config()`가 이미 만든 `AppConfig` 인스턴스의 설정도 다시 읽는다 (#92)
- messaging: `RedisStreamClient.from_url()`이 `unix://` 소켓 URL을 받는다 (#99)

### 기타

- ruff lint 규칙(E, F, I, N, UP)을 적용하고 타입 표기를 PEP 695 문법으로 바꿨다. 동작은 같다 (#84)
- 테스트: forkserver에서의 `MultiProcessManager` 통합 테스트, 외부 환경이 없으면 skip하는 테스트 정리 (#65, #71, #72, #73)
