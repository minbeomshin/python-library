from abc import ABC, abstractmethod


class IDelegate(ABC):
    pass


class Action(IDelegate):
    @abstractmethod
    def invoke(self) -> None:
        pass


class Action1[T1](IDelegate):
    @abstractmethod
    def invoke(self, t1: T1) -> None:
        pass


class Action2[T1, T2](IDelegate):
    @abstractmethod
    def invoke(self, t1: T1, t2: T2) -> None:
        pass


class Action3[T1, T2, T3](IDelegate):
    @abstractmethod
    def invoke(self, t1: T1, t2: T2, t3: T3) -> None:
        pass


class Action4[T1, T2, T3, T4](IDelegate):
    @abstractmethod
    def invoke(self, t1: T1, t2: T2, t3: T3, t4: T4) -> None:
        pass


class Action5[T1, T2, T3, T4, T5](IDelegate):
    @abstractmethod
    def invoke(self, t1: T1, t2: T2, t3: T3, t4: T4, t5: T5) -> None:
        pass


class Action6[T1, T2, T3, T4, T5, T6](IDelegate):
    @abstractmethod
    def invoke(self, t1: T1, t2: T2, t3: T3, t4: T4, t5: T5, t6: T6) -> None:
        pass


class Func[R](IDelegate):
    @abstractmethod
    def invoke(self) -> R:
        pass


class Func1[T1, R](IDelegate):
    @abstractmethod
    def invoke(self, t1: T1) -> R:
        pass


class Func2[T1, T2, R](IDelegate):
    @abstractmethod
    def invoke(self, t1: T1, t2: T2) -> R:
        pass


class Func3[T1, T2, T3, R](IDelegate):
    @abstractmethod
    def invoke(self, t1: T1, t2: T2, t3: T3) -> R:
        pass


class Func4[T1, T2, T3, T4, R](IDelegate):
    @abstractmethod
    def invoke(self, t1: T1, t2: T2, t3: T3, t4: T4) -> R:
        pass


class Func5[T1, T2, T3, T4, T5, R](IDelegate):
    @abstractmethod
    def invoke(self, t1: T1, t2: T2, t3: T3, t4: T4, t5: T5) -> R:
        pass


class Func6[T1, T2, T3, T4, T5, T6, R](IDelegate):
    @abstractmethod
    def invoke(self, t1: T1, t2: T2, t3: T3, t4: T4, t5: T5, t6: T6) -> R:
        pass
