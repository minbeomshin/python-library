from datetime import timedelta

from python_library.messaging.transport.in_memory.in_memory_stream_client import (
    InMemoryStreamClient,
)
from python_library.thread.thread import abFixedDelayThreading


class LocalBusSweeper(abFixedDelayThreading):
    def __init__(self, bus: InMemoryStreamClient, interval: timedelta) -> None:
        super().__init__(interval)
        self.daemon = True
        self._bus = bus

    def action(self) -> None:
        self._bus.trim_all()
