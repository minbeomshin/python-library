# singleton

Singleton 패턴을 제공하는 패키지.
`python_library` 내의 `AppConfig`, `BaseConfLogger`, `AppCategory` 등이 이를 상속한다.

## 클래스 구조

```
Singleton
  instance(*args, **kwargs) -> Self
  has_instance() -> bool   # 이 클래스의 인스턴스가 이미 만들어졌는지 (만들지 않고 확인)
  reset() -> None          # 테스트 전용
```

---

## 사용법

`Singleton`을 상속하고, 반드시 `.instance()`로 접근한다.

```python
from python_library.singleton.singleton import Singleton

class MyConfig(Singleton):
    def __init__(self):
        self.value = 42

config1 = MyConfig.instance()
config2 = MyConfig.instance()
assert config1 is config2  # True — 동일 인스턴스
```

---

## 설계 의도

`Singleton`을 상속하는 클래스는 정의되는 순간(`__init_subclass__`) 자기 전용 잠금과 인스턴스 칸을 받는다.
그래서 상위 클래스가 이미 인스턴스를 만들었어도 하위 클래스는 자기 인스턴스를 따로 만든다.
둘 다 이름이 바뀌는 비공개 속성(`_Singleton__lock`, `_Singleton__instance`)이라 하위 클래스가 `_LOCK`·`_instance` 같은 이름을 써도 겹치지 않는다.

```python
class Parent(Singleton): ...
class Child(Parent): ...

Parent.instance() is Child.instance()  # False — 클래스마다 따로
```

### `__init_subclass__`를 오버라이드할 때

하위 클래스에서 `__init_subclass__`를 오버라이드하면 반드시 `super().__init_subclass__()`를 부른다.
부르지 않으면 그 아래 클래스가 자기 칸을 받지 못해 상위 클래스의 인스턴스를 받는다.

```python
class Base(Singleton):
    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)  # 빠뜨리면 Child.instance()가 Base 인스턴스를 돌려준다
        REGISTRY.append(cls)

class Child(Base): ...
```

### 스레드 안전

첫 `instance()`를 여러 스레드가 동시에 불러도 인스턴스는 하나만 만들어지고, 생성자도 한 번만 실행된다.
이중 확인 잠금으로, 인스턴스가 없을 때만 그 클래스의 잠금을 잡고 다시 확인한 뒤 만든다.
만든 뒤의 `instance()` 호출은 잠금을 잡지 않는다.

```python
class Singleton:
    __lock: ClassVar[threading.RLock] = threading.RLock()
    __instance: ClassVar["Singleton | None"] = None

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        cls.__lock = threading.RLock()
        cls.__instance = None

    @classmethod
    def instance(cls, *args, **kwargs):
        if cls.__instance is None:
            with cls.__lock:
                if cls.__instance is None:
                    cls.__instance = cls(*args, **kwargs)
        return cls.__instance
```

잠금은 클래스마다 따로라서 서로 다른 싱글톤의 첫 생성은 서로 기다리지 않는다.
생성자 안에서 다른 싱글톤의 `instance()`를 불러도 된다. 생성자 안에서 자기 클래스의 `instance()`를 다시 부르면 멈추지 않고 `RecursionError`가 난다(잠금이 `RLock`이다).

단, 생성자끼리 서로의 `instance()`를 부르는 순환은 만들지 않는다.
한 스레드에서는 끝없이 재귀해 `RecursionError`가 나고, 두 스레드가 동시에 부르면 각자 자기 잠금을 쥔 채 상대 잠금을 기다리며 멈춘다.

```python
class A(Singleton):
    def __init__(self):
        self.b = B.instance()

class B(Singleton):
    def __init__(self):
        self.a = A.instance()  # A ↔ B 순환: 금지
```

#### fork 주의

`os.fork()`로 자식 프로세스를 만들 때, fork 순간 다른 스레드가 첫 생성 중이었다면 자식 프로세스에서 그 클래스의 `instance()`가 멈춘다. OS와 관계없다.
잠금은 잡힌 상태로 복사되지만 잠금을 잡았던 스레드는 자식에 복사되지 않기 때문이다.

- 해당한다: `os.fork()`를 직접 부르는 경우, `multiprocessing` 시작 방식을 `fork`로 정한 경우, `os.fork()`로 워커를 만드는 prefork 서버(gunicorn, Celery prefork 풀 등)
- 해당하지 않는다: `multiprocessing` 기본 시작 방식(Python 3.14부터 macOS를 제외한 POSIX는 `forkserver`, macOS·Windows는 `spawn`)

---

## 주의: 직접 생성 금지

`MyConfig()` 처럼 직접 생성하면 Singleton을 우회한다.
반드시 `MyConfig.instance()`로만 접근한다.

---

## 주의: 테스트에서 리셋

테스트 간 Singleton 상태를 초기화하려면 `reset()`을 호출한다.
호출한 클래스의 인스턴스만 비우며, 다음 `instance()` 호출이 새 인스턴스를 만든다.
상위 클래스나 하위 클래스의 인스턴스에는 영향을 주지 않는다.

```python
AppLogger.reset()
AppLogger.set_config("./tests/logging_json.conf", "python-library")
```

`_Singleton__instance`·`_Singleton__lock`에 직접 대입하지 않는다.
