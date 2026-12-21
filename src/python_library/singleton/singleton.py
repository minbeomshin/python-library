import threading
from typing import Any, ClassVar, Self, cast


class Singleton:
    __lock: ClassVar[threading.RLock] = threading.RLock()
    __instance: ClassVar[Singleton | None] = None

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        # 상속된 인스턴스를 읽으면 하위 클래스가 상위 클래스의 인스턴스를 받으므로 클래스마다 따로 둔다.
        # 이름이 _Singleton__lock·_Singleton__instance로 바뀌어 하위 클래스의 속성 이름과 겹치지 않는다.
        # 생성자가 자기 클래스의 instance()를 다시 부르면 Lock은 멈추므로 RLock으로 RecursionError가 나게 한다
        cls.__lock = threading.RLock()
        cls.__instance = None

    @classmethod
    def instance(cls, *args: Any, **kwargs: Any) -> Self:
        if cls.__instance is None:
            with cls.__lock:
                if cls.__instance is None:
                    cls.__instance = cls(*args, **kwargs)
        return cast(Self, cls.__instance)

    @classmethod
    def has_instance(cls) -> bool:
        return cls.__instance is not None

    @classmethod
    def reset(cls) -> None:
        """테스트 전용. 이 클래스의 인스턴스를 비워 다음 instance() 호출이 새로 만들게 한다."""
        with cls.__lock:
            cls.__instance = None
