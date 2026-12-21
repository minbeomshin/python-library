import math
from datetime import timedelta


class StateTtl:
    """``IStateStore`` 구현이 함께 쓰는 TTL 규칙."""

    @staticmethod
    def to_milliseconds(ttl: timedelta) -> int:
        """0 이하면 ``ValueError``를 던진다. 내림하면 ``ttl``보다 일찍 사라지므로 올림한다."""
        if ttl <= timedelta(0):
            raise ValueError("ttl must be positive")
        return math.ceil(ttl / timedelta(milliseconds=1))
