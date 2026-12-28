# thread

멀티스레드 기반 병렬 작업을 위한 패키지.
`process` 패키지와 거의 동일한 설계를 따르되, `threading.Thread` 기반이다.

## 클래스 구조

```
threading.Thread
└── abThread (ABC)              # 스레드 기본 추상 클래스
    ├── abThreading (ABC)       # 반복 실행 스레드 (stop 신호까지 루프)
    │   ├── abFixedDelayThreading (ABC)  # 끝난 뒤 일정 시간을 쉬고 반복
    │   └── abFixedRateThreading (ABC)   # 정해진 시각마다 반복
    ├── QueueThread (ABC)       # 공유 큐를 사용하는 작업 스레드
    │   └── QueueThreading      # 반복 실행 + 공유 큐
    └── MultiThreadManager      # 여러 스레드를 함께 시작·정지
        └── QueueThreadManager  # 공유 큐를 만들어 QueueThread에 연결
```

---

## 사용법

### 1. 단순 스레드 (abThread)

`abThread`를 상속하고 `action()`만 구현한다.
`action()`은 **한 번** 실행된다.

```python
from python_library.thread.thread import abThread

class MyThread(abThread):
    def action(self) -> None:
        print("MyThread!")

thread = MyThread()
thread.start()
```

### 2. 일정 간격으로 반복하는 스레드 (abFixedDelayThreading, abFixedRateThreading)

`stop()`할 때까지 `action()`을 반복한다. 무엇을 일정하게 지키는지에 따라 고른다.

| | `abFixedDelayThreading(delay)` | `abFixedRateThreading(interval)` |
|---|---|---|
| 일정한 것 | `action()`이 끝난 뒤 쉬는 시간 | `action()`을 시작하는 시각의 간격 |
| 1초로 정하고 `action()`이 0.3초 걸릴 때 시작 시각 | 0, 1.3, 2.6초 | 0, 1, 2초 |
| `action()`이 정한 시간보다 오래 걸릴 때 | 끝난 뒤 항상 `delay`만큼 쉰다 | 지나간 시각은 건너뛰고 다음 시각에 실행한다 |
| 맞는 일 | 상태 확인, 정리 | 일정한 주기의 측정·집계 |

```python
from datetime import timedelta

from python_library.thread.thread import abFixedDelayThreading

class HealthChecker(abFixedDelayThreading):
    def __init__(self) -> None:
        super().__init__(delay=timedelta(seconds=10))

    def action(self) -> None:
        print("check!")

checker = HealthChecker()
checker.start()
...
checker.stop()  # 기다리는 중이면 남은 시간을 기다리지 않고 끝난다
checker.join()
```

- 첫 `action()`은 `start()` 직후 실행한다.
- `on_exception()`이 예외를 삼키면 똑같이 기다린 뒤 계속 반복한다.
- `abFixedRateThreading`도 운영체제 스케줄링과 GIL 때문에 매번 조금 늦게 시작할 수 있다. 늦은 만큼 다음 시각이 밀리지는 않는다.

### 3. 큐 기반 스레드 (QueueThread)

공유 큐에서 Job을 꺼내 처리하는 패턴.

```python
from python_library.thread.queue_thread import QueueThread

class MyWorkerThread(QueueThread):
    def action(self) -> None:
        while not self.is_stop():
            job = self.pop_shared_queue(self.name, timeout=1)  # 이름 지정 큐, 최대 1초 대기
            if job is None:
                continue

            job.execute()
```

### 4. 매니저 (QueueThreadManager)

워커 스레드를 묶어 관리한다. `action()`에서 매니저 자신의 큐를 소비하거나 다른 로직을 수행한다. 공유 큐가 필요 없으면 `MultiThreadManager`를 쓴다([매니저 고르기](#매니저-고르기)).

```python
from python_library.thread.queue_thread_manager import QueueThreadManager

class MyManager(QueueThreadManager):
    def action(self) -> None:
        while not self.is_stop():
            job = self.pop_shared_queue(self.name, timeout=1)
            if job is None:
                continue

            job.execute()
```

### 5. 조립 및 실행

```python
manager = MyManager()

thread1 = MyWorkerThread()
thread2 = MyWorkerThread()
thread3 = MyWorkerThread()
thread4 = MyWorkerThread()

manager.append(thread1)
manager.append(thread2)
manager.append(thread3)
manager.append(thread4)

# 이름 지정 큐: 특정 스레드에만 전달
manager.push_shared_queue("MyWorkerThread1", MyJob())
manager.push_shared_queue("MyWorkerThread2", MyJob())
manager.push_shared_queue("MyWorkerThread3", MyJob())
manager.push_shared_queue("MyWorkerThread4", MyJob())

# 매니저 자신의 큐
manager.push_shared_queue("MyManager1", MyJob())

manager.start()

while True:
    time.sleep(5)
```

---

## 설계 의도

### process 패키지와의 차이

스레드는 **같은 메모리를 공유**하므로 스스로 동기화하는 `JobQueue`(deque + `Condition`)를 사용한다.
락은 큐 내부에 있으므로 스레드·매니저는 큐에 위임만 한다.
프로세스는 메모리가 분리되므로 프로세스 간 안전한 `multiprocessing.Manager().Queue()`를 사용한다.

### 공유 큐 두 가지

| 큐 | 메서드 | 설명 |
|---|---|---|
| 공용 큐 | `push_shared_job_queue(job)` | 모든 스레드가 경쟁적으로 소비 |
| 이름 지정 큐 | `push_shared_queue("이름", job)` | 특정 스레드에만 전달 |

### 매니저 고르기

| | MultiThreadManager | QueueThreadManager[T] |
|---|---|---|
| 하는 일 | 스레드 시작·정지 | 시작·정지 + 공유 큐 |
| `append()`할 수 있는 스레드 | `abThread` (`QueueThread`를 넣으면 `TypeError`) | `abThread`, `QueueThread` |

`T`는 공유 큐에 넣는 아이템의 타입이다. 공용 큐와 이름 지정 큐가 모두 같은 `T`를 쓴다.

두 매니저 모두 `abThread`를 상속하므로 그 자체도 스레드로 동작한다. 매니저를 다른 매니저에 넣을 수 있지만 공유 큐는 이어지지 않는다.
`start()` 호출 시 하위 스레드들을 모두 시작하고, `action()`을 실행한 후 `join()`으로 완료를 기다린다.

### stop 전파

`manager.stop()` 호출 시 관리 중인 모든 하위 스레드에도 `stop()`이 전파된다.
큐에서 기다리는 스레드는 `pop`의 `timeout`이 지난 뒤 `is_stop()`을 확인하고 종료하므로, 루프는 반드시 `while not self.is_stop()`으로 작성한다.

### 같은 이름의 스레드

같은 이름으로 여러 스레드를 `append`하면 이름 지정 큐 하나를 공유한다(기존 큐 재사용).

### 예외 처리 (on_exception)

`action()`에서 예외가 발생하면 `run()`이 이를 잡아 `on_exception(e)`를 호출한다.
**기본 구현은 예외를 다시 던진다(fail-loud)** — 표준 `threading.Thread`와 동일하게
단발형은 종료되고, 루프형(`abThreading`/`abFixedDelayThreading`/`abFixedRateThreading`/`QueueThreading`)은 루프가 끝난다(fail-fast).
라이브러리가 실패를 조용히 삼키지 않도록 한 의도적 기본값이다.

"한 job이 실패해도 계속 도는" resilient 워커가 필요하면 `on_exception`을 오버라이드해
예외를 삼킨다(다시 던지지 않는다).

```python
class MyWorker(QueueThreading):
    def on_exception(self, e: Exception) -> None:
        logger.error("job failed, continuing: %s", e)  # 삼키고 계속
```

스레드 예외는 `start()`/`join()` 호출 측으로 전파되지 않으므로(기본값은
`threading.excepthook`으로 traceback 출력 후 종료), 호출 측이 실패를 인지해야 한다면
`on_exception`에서 별도로 신호를 전달해야 한다.

### 이름 자동 생성

`ClassNameGenerator`를 통해 이름을 지정하지 않으면 `MyWorkerThread1`, `MyWorkerThread2`처럼 클래스별로 순번이 붙는다.
`push_shared_queue("MyWorkerThread1", job)` 형태로 이름을 키로 사용하므로 정확한 이름 확인이 중요하다.
