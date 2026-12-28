# process

멀티프로세스 기반 병렬 작업을 위한 패키지.

## 클래스 구조

```
multiprocessing.Process
└── abProcess (ABC)             # 프로세스 기본 추상 클래스
    ├── abProcessing (ABC)      # 반복 실행 프로세스 (stop 신호까지 루프)
    └── QueueProcess            # 공유 큐를 쓰는 프로세스
        └── QueueProcessing     # 반복 실행 + 공유 큐

MultiProcessManager             # 여러 프로세스를 함께 시작·감시·정지 (abThread 상속, 감시는 ProcessMonitor에 맡김)
└── QueueProcessManager         # 공유 큐를 만들어 QueueProcess에 연결

ProcessMonitor                  # 프로세스의 비정상 종료를 감시 (abFixedDelayThreading 상속)
```

---

## 사용법

### 1. 프로세스 정의

`QueueProcess`를 상속하고 `action()`만 구현한다. 공유 큐가 필요 없으면 `abProcess`를 상속한다.

```python
import os
import time

from python_library.job.job import IJob
from python_library.process.queue_process import QueueProcess


class MyJob(IJob):
    def execute(self) -> None:
        print("job executed")


class MyProcess(QueueProcess):
    def action(self) -> None:
        while not self.is_stop():
            job = self.pop_shared_queue(self.name, timeout=1)  # 이름 지정 큐, 최대 1초 대기
            if job is None:
                continue

            print(f"pid: {os.getpid()}")
            job.execute()
```

### 2. 매니저 정의

`QueueProcessManager`를 상속하고 `action()`을 구현한다. 공유 큐가 필요 없으면 `MultiProcessManager`를 쓴다([매니저 고르기](#매니저-고르기)).
매니저 자체도 스레드로 동작하며, 하위 프로세스를 시작하고 관리한다. 1~3절의 코드를 한 파일에 이어 붙이면 그대로 실행된다.

```python
from python_library.process.queue_process_manager import QueueProcessManager

class MyManager(QueueProcessManager):
    def action(self) -> None:
        while not self.is_stop():
            job = self.pop_shared_queue(self.name, timeout=1)
            if job is None:
                continue

            job.execute()
```

### 3. 조립 및 실행

```python
if __name__ == "__main__":
    process1 = MyProcess()
    process2 = MyProcess()

    manager = MyManager()
    manager.append(process1)
    manager.append(process2)

    # 이름 지정 큐: 특정 프로세스에만 전달
    manager.push_shared_queue("MyProcess1", MyJob())
    manager.push_shared_queue("MyProcess2", MyJob())
    manager.push_shared_queue("MyManager1", MyJob())  # 매니저 자신의 큐

    manager.start()

    time.sleep(10)
    manager.shutdown()  # 하위 프로세스와 Manager 서버 프로세스까지 종료
```

Python 3.14부터 macOS를 제외한 POSIX(Linux 등)의 multiprocessing 기본 시작 방식이 `fork`에서 `forkserver`로 바뀌었다. 이 패키지는 시작 방식을 따로 정하지 않으므로 다음을 지킨다.

- 매니저를 만들고 프로세스를 시작하는 코드는 모두 `if __name__ == "__main__":` 아래에 둔다. `QueueProcessManager()`는 만드는 것만으로도 `multiprocessing.Manager()`가 서버 프로세스를 띄우기 때문에, 시작 호출만 보호해서는 안 된다. 자식 프로세스가 실행 파일을 다시 import할 때 프로세스를 또 띄우지 않게 하기 위해서다.
- REPL이나 Jupyter에서 정의한 프로세스 클래스는 자식이 찾지 못한다. 이런 환경에서는 프로세스 클래스를 별도 모듈에 정의하고 import해서 쓴다.
- `abProcess` 하위 클래스는 모듈 최상단에 정의하고, pickle할 수 없는 값(`threading.Lock` 같은 threading 동기화 객체, 람다, 열린 연결 등)을 속성으로 들고 시작하지 않는다. 자식 프로세스로 넘길 때 객체를 pickle하기 때문이다. pickle하지 못하면 `manager.start()`가 예외를 던진다([시작](#시작-start)). 이런 값은 `action()` 안에서 만든다. `multiprocessing.Lock`, `Event`, `Queue`처럼 프로세스 사이에 공유하는 동기화 객체는 pickle되므로 속성으로 들고 시작해도 된다.
- `if __name__ == "__main__":` 안에서 정한 실행 중 상태는 자식에 이어지지 않는다. `AppLogger.set_config()`, `AppConfig.set_config()` 같은 클래스 수준 설정과 싱글턴 인스턴스가 여기에 해당하므로, 자식에서 쓰려면 `action()` 안에서 다시 설정한다.
- 보호 밖 모듈 최상단의 코드는 사정이 다르다. forkserver는 실행 파일을 미리 한 번 import해 두고 그 상태에서 자식을 만들기 때문에, 최상단 코드는 forkserver에서 한 번 더 실행되고 그 결과가 자식에 이어진다. 하지만 연결 같은 부수 효과도 한 번 더 생기므로 여기에 기대지 말고, 자식이 쓸 상태는 `action()` 안에서 만든다.

---

## 설계 의도

### Template Method 패턴

`action()`만 오버라이드하면 프로세스를 만들 수 있다.
생명주기(start, stop, is_running)는 `abProcess`가 모두 관리한다.

### abProcess vs abProcessing

| | abProcess | abProcessing |
|---|---|---|
| `action()` 실행 | **한 번** 실행 후 종료 | `is_stop()`이 True가 될 때까지 **반복** |
| 용도 | 단발성 작업 | 폴링 루프, 상주 워커 |

### 매니저 고르기

| | MultiProcessManager | QueueProcessManager[T] |
|---|---|---|
| 하는 일 | 프로세스 시작·감시·정지 | 시작·감시·정지 + 공유 큐 |
| `append()`할 수 있는 프로세스 | `abProcess` (`QueueProcess`를 넣으면 `TypeError`) | `abProcess`, `QueueProcess` |
| `multiprocessing.Manager()` 서버 프로세스 | 띄우지 않는다 | 만들 때 띄운다 |

`T`는 공유 큐에 넣는 아이템의 타입이다. 공용 큐와 이름 지정 큐가 모두 같은 `T`를 쓴다.

### 공유 큐 두 가지

| 큐 | 메서드 | 설명 |
|---|---|---|
| 공용 큐 | `push_shared_job_queue(job)` | 모든 프로세스가 경쟁적으로 소비 |
| 이름 지정 큐 | `push_shared_queue("이름", job)` | 특정 프로세스에만 전달 |

`QueueProcessManager`가 `multiprocessing.Manager()`로 큐를 생성해, `append()`한 `QueueProcess`에 주입한다.
프로세스 간 메모리가 분리되므로 반드시 `multiprocessing.Queue`를 사용한다.

`Manager().Queue()`는 그 자체로 프로세스 간 안전하므로 별도 Lock을 두지 않는다.
`pop_shared_*(…, timeout)`은 `get(timeout=…)`으로 꺼내며, 잡이 없으면 `None`을 반환한다.

| `timeout` | 동작 |
|---|---|
| `0` (기본값) | 기다리지 않고 바로 반환 |
| 양수 | 최대 그 시간(초)만큼 기다린 뒤, 잡이 없으면 `None` |

### 이름 자동 생성

`ClassNameGenerator`를 통해 이름을 지정하지 않으면 `MyProcess1`, `MyProcess2`처럼 클래스별로 순번이 붙는다.
`push_shared_queue("MyProcess1", job)` 형태로 이름을 키로 사용하므로 정확한 이름 확인이 중요하다.

이름이 겹쳐도 `QueueProcessManager.append()`는 오류를 내지 않고 두 프로세스가 같은 큐를 나눠 쓰게 한다. 자동 이름은 다음 경우에 겹칠 수 있으므로, 이때는 `name`을 직접 지정해 겹치지 않게 한다.

- `name`을 직접 지정한 이름과 자동 이름이 같은 경우: 순번은 직접 지정한 이름을 보지 않고 센다.
- 매니저와 프로세스의 클래스 이름이 같은 경우: 매니저(`abThread`)와 프로세스(`abProcess`)는 순번을 따로 세지만 같은 공유 큐 dict에 이름을 등록한다.
- 여러 스레드가 동시에 프로세스를 만드는 경우: 순번을 세는 동안 잠그지 않는다.
- 자식 프로세스 안에서 프로세스를 만드는 경우: 순번은 프로세스마다 따로 센다.
  - forkserver(Python 3.14부터 macOS를 제외한 POSIX의 기본값)와 spawn(macOS·Windows의 기본값)에서는 자식마다 1부터 다시 세므로, 자식이 만든 `MyProcess1`이 부모의 `MyProcess1`과 겹친다.
  - fork에서는 자식이 fork 시점의 순번을 복사해 이어 세므로, 형제 자식끼리 같은 순번을 받고 부모가 fork 뒤에 만드는 이름과도 겹친다.

### Event 기반 정지

`stop()` 호출 시 내부 `multiprocessing.Event`를 set한다.
`is_stop()`, `is_running()`으로 외부에서 상태를 확인할 수 있다.

`manager.stop()`은 관리 중인 모든 하위 프로세스에 `stop()`을 전파한다.
큐에서 기다리는 프로세스는 `pop`의 `timeout`이 지난 뒤 `is_stop()`을 확인하고 종료하므로, 루프는 반드시 `while not self.is_stop()`으로 작성한다.

### 시작 (start)

`manager.start()`는 호출한 스레드에서 하위 프로세스를 `append()`한 순서대로 시작한 뒤 매니저 스레드를 시작한다.
하위 프로세스 시작이 실패하면(예: forkserver·spawn에서 pickle할 수 없는 속성) 그 예외가 `manager.start()`를 부른 쪽으로 던져지고 매니저 스레드는 시작하지 않는다. 이 예외는 매니저의 `on_exception()`을 거치지 않는다. `start()`는 한 번만 부를 수 있고, 실패한 뒤에 다시 불러도 `RuntimeError`가 난다. 이미 시작한 프로세스가 들어 있으면 아무것도 시작하지 않고 `RuntimeError`를 던진다.
앞서 시작한 하위 프로세스는 자동으로 정리하지 않으므로 `shutdown()`으로 정리한다. 시작 실패는 코드를 고쳐야 하는 오류이므로 원인을 고친 뒤 다시 실행한다.

### 종료 (shutdown)

다 쓴 매니저는 `shutdown(timeout)`으로 정리한다. `stop()`은 정지 신호만 보내고 끝나기를 기다리지 않는다.
특히 `QueueProcessManager()`는 공유 큐를 들고 있는 `multiprocessing.Manager()` 서버 프로세스를 띄우므로, `shutdown()`을 부르지 않으면 서버 프로세스가 GC나 인터프리터 종료 때까지 남아, 매니저를 여러 번 만드는 코드에서 프로세스와 소켓이 쌓인다.

`shutdown(timeout)`은 다음 순서로 동작한다. 매니저 스레드 밖에서 부르고, 여러 번 불러도 된다.

1. `stop()`으로 매니저와 하위 프로세스에 정지를 알린다.
2. 매니저 스레드와 하위 프로세스가 끝나기를 최대 `timeout`초 기다린다.
3. 그때까지 끝나지 않으면 하위 프로세스에 `terminate()`(SIGTERM)를 보내고 최대 `timeout`초 더 기다린다. 여기까지 최대 `2 × timeout`초 걸린다. terminate된 프로세스의 `exitcode`는 `-SIGTERM`이다.
4. `QueueProcessManager`면 Manager 서버 프로세스를 종료한다. 앞 단계에서 예외가 나도 종료한다. 이후로는 공유 큐를 쓸 수 없다. 서버는 보통 바로 끝나지만, 늦으면 `multiprocessing`이 1초씩 기다리며 terminate·kill하므로 최대 약 2초가 더 걸린다.

`action()` 예외로 매니저 스레드가 먼저 끝났어도 하위 프로세스가 남아 있으면 2·3번을 한다. `manager.start()`를 부르지 않고 하위 프로세스를 직접 시작했다면, 하위 프로세스는 1번의 정지 신호만 받고 `shutdown()`은 기다리지 않는다(`QueueProcessManager`는 바로 서버를 끈다). SIGTERM 핸들러를 단 하위 프로세스는 3번 뒤에도 살아 있을 수 있고, 남은 non-daemon 프로세스는 인터프리터 종료를 막는다.

Ctrl+C(SIGINT)는 포그라운드 프로세스 그룹 전체에 전달되므로, 하위 프로세스는 `shutdown()`과 무관하게 `KeyboardInterrupt`로 먼저 끝난다.

2번 단계 안에 끝난 하위 프로세스는 진행 중인 `action()`을 마치고 정상 종료한다. 3번 단계에서 terminate된 프로세스는 Python 코드가 더 실행되지 않고 바로 끝나므로 다음 문제가 생긴다.

- 처리 중이던 작업과, 큐에서 꺼냈지만 아직 처리하지 못한 잡이 사라진다.
- `finally`·`atexit`·`with` 정리 코드(파일 flush, 임시 파일 삭제, 트랜잭션 커밋 등)가 실행되지 않는다.
- 잡고 있던 `multiprocessing.Lock` 같은 동기화 객체가 풀리지 않아, 같은 객체를 기다리는 다른 프로세스가 멈출 수 있다.

terminate까지 가지 않으려면 하위 프로세스의 루프를 `while not self.is_stop()`으로 작성하고, `timeout`을 `action()` 한 번에 걸리는 시간보다 길게 준다.

`QueueProcessManager.shutdown()`은 큐에 남은 잡을 처리하지 않고 Manager 서버와 함께 버린다. 하위 프로세스가 공유 큐에 넣은 결과를 읽어야 하면 `shutdown()` 전에 읽는다.

```python
manager.stop()
manager.join()
result = manager.pop_shared_queue(manager.name, timeout=1)  # Manager 서버가 살아 있을 때 읽는다
manager.shutdown()
```

### 비정상 종료 감지 (on_abnormal_exit)

하위 프로세스가 SIGKILL(OOM 등)이나 처리하지 않은 예외로 죽은 것을 알려면 매니저에서 `on_abnormal_exit()`를 오버라이드한다. 죽은 프로세스의 이름과 `exitcode`를 받는다. 시그널로 죽으면 `exitcode`는 `-9`처럼 음수다.

```python
import threading


class WatchingManager(QueueProcessManager):
    def __init__(self) -> None:
        super().__init__()
        self.failed = threading.Event()

    def on_abnormal_exit(self, process_name: str, exitcode: int) -> None:
        logger.error("process %s died: exitcode=%s", process_name, exitcode)
        self.failed.set()


manager = WatchingManager()
manager.append(MyProcess())
manager.start()

manager.failed.wait()
manager.shutdown()
```

- 감시는 매니저가 품은 `ProcessMonitor`가 한다. 오버라이드하지 않아도 감시 스레드는 뜨고, 알림만 없다. `multiprocessing.Process`를 상속한 프로세스(`abProcess` 등)만 넣을 수 있고, 아니면 `start()`가 `TypeError`를 던진다. 감시 스레드가 모든 하위 프로세스를 0.1초마다 확인하므로, 매니저의 `action()`이 도는 중이거나 다른 프로세스가 살아 있어도 최대 약 0.1초 안에 알린다.
- `exitcode`가 0인 정상 종료와, 매니저의 `stop()`·`shutdown()`을 부른 뒤의 종료는 알리지 않는다. 정지를 요청한 뒤에는 SIGKILL로 죽어도 알리지 않는다.
- 감시 스레드에서 하나씩 불린다. 안에서 `manager.stop()`은 불러도 되지만, 감시 스레드가 끝나기를 기다리는 `manager.shutdown()`과 `manager.join()`은 부르지 않는다.
- 짧게 끝내고, 알림 전송처럼 오래 걸리는 일은 신호만 남겨 밖에서 한다. 도는 동안에는 감시도 멈추므로 다음 문제가 생긴다.
  - 다음 알림이 늦어진다. 그사이 죽은 프로세스는, 알리기 전에 `stop()`이나 `shutdown()`을 부르면 알리지 않는다.
  - `shutdown()`은 하위 프로세스가 모두 끝났어도 최대 `2 × timeout`초를 기다리고, 이미 끝난 프로세스의 pid에 SIGTERM을 보낼 수 있다.
- 예외를 던지면 stderr에 출력하고 감시를 계속한다. `on_exception()`은 거치지 않는다. `sys.exit()`를 불러도 프로그램은 끝나지 않는다.
- `QueueProcessManager`면 공유 큐에 넣어 `action()`에서 처리해도 된다. 죽은 프로세스가 큐에서 이미 꺼낸 잡은 돌아오지 않는다.
- 죽은 직후 감시 스레드가 확인하기 전(보통 0.1초 이내)에 `stop()`이나 `shutdown()`을 부르면 드물게 끝나지 않을 수 있다. 프로세스가 `is_stop()`을 확인하다 SIGKILL로 죽으면 `multiprocessing.Event`의 잠금이 풀리지 않기 때문이다. 알림을 받은 뒤에 부르면 그 프로세스 때문에 멈추지 않는다.
- 죽은 프로세스를 다시 시작하거나 나머지를 멈추지는 않는다. 대응은 오버라이드한 쪽이 정한다.
- `start()`한 뒤에는 `append()`할 수 없고 `RuntimeError`가 난다. 매니저의 `action()` 안에서도 마찬가지다.

다음 경우에는 스스로 죽은 것이 아니어도 알릴 수 있다.

- Ctrl+C: 하위 프로세스가 `shutdown()`보다 먼저 `KeyboardInterrupt`로 끝나 `exitcode` 1로 알린다.
- `shutdown()`을 부르지 않고 프로그램이 끝날 때: `action()`이 예외로 끝난 뒤라면, 인터프리터가 정리하는 daemon 하위 프로세스를 `-15`로, forkserver에서는 정상 종료한 하위 프로세스를 255로 알릴 수 있다. 다 쓴 매니저는 `shutdown()`으로 정리한다.
- `exitcode` 255: forkserver에서 종료 상태를 읽지 못했다는 뜻일 수 있다. forkserver 프로세스가 죽으면 하위 프로세스가 살아 있어도 모두 255로 알린다. 이때 `shutdown()`은 정지 신호만 보내고, 하위 프로세스가 끝나기를 기다리거나 terminate하지 못한다.

fork·spawn에서 `SIGCHLD`를 무시하거나 다른 코드가 `os.waitpid(-1, ...)`로 자식을 먼저 거두면 종료 상태를 읽을 수 없다. 이때는 죽은 프로세스를 살아 있다고 보고 알리지 않으며, `manager.join()`도 끝나지 않는다.

> 주의: 매니저가 도는 동안 하위 프로세스의 `is_alive()`, `is_running()`, `exitcode`, `join()`, `close()`와 `multiprocessing.active_children()`을 다른 스레드에서 부르지 않는다.
> 감시 스레드가 확인하기 전에 `close()`한 프로세스는 `exitcode`를 읽을 수 없어, 비정상 종료였어도 알리지 않는다.
> forkserver에서 두 스레드가 종료 상태를 함께 읽으면 `exitcode`가 255로 남아, 정상 종료를 비정상 종료로 알릴 수 있다.
> 다른 프로세스를 시작할 때도 `multiprocessing`이 기존 자식의 종료 상태를 확인하므로, 시작과 종료가 정확히 겹치면 드물게 같은 일이 생길 수 있다.

하위 프로세스가 모두 끝나기를 기다릴 때도 `is_alive()`로 확인하지 말고 `manager.join()`을 쓴다. 매니저는 `action()`이 끝난 뒤 하위 프로세스가 모두 끝나기를 기다린다.

```python
# 쓰지 않는다: is_alive()가 감시 스레드와 동시에 종료 상태를 읽어 정상 종료를 255로 알릴 수 있다
class MyManager(MultiProcessManager):
    def action(self) -> None:
        while any(worker.is_alive() for worker in self.workers):
            time.sleep(0.1)


# action()에서 기다리지 않고 밖에서 기다린다
manager.start()
manager.join()
manager.shutdown()
```

### 예외 처리 (on_exception)

`action()` 예외는 `run()`이 잡아 `on_exception(e)`를 호출한다. **기본은 예외를 다시
던진다(fail-loud)** — 단발형(`abProcess`)은 종료, 루프형(`abProcessing`/`QueueProcessing`)은
루프가 끝난다. resilient 워커가 필요하면 `on_exception`을 오버라이드해 예외를 삼긴다.

```python
class MyProcess(abProcess):
    def on_exception(self, e: Exception) -> None:
        logger.error("process %s failed, continuing: %s", self.name, e)  # 삼키고 계속
```

> 주의: `on_exception`은 **자식 프로세스 안에서** 실행된다. 메모리가 분리되므로
> 부모 프로세스의 상태를 직접 바꿀 수 없다. 부모가 실패를 인지해야 한다면
> `multiprocessing.Queue`(공유 큐)에 실패 정보를 push하는 식으로 전달한다.
> 죽었다는 사실과 `exitcode`만 필요하면 매니저의 [`on_abnormal_exit()`](#비정상-종료-감지-on_abnormal_exit)를 쓴다.
