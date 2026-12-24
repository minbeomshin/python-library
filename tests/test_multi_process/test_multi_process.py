import os
from collections.abc import Iterator

import pytest

from python_library.process.queue_process import QueueProcessing
from python_library.process.queue_process_manager import QueueProcessManager

WORKER_COUNT = 2

Reply = tuple[str, int, int]


class DoublingWorker(QueueProcessing):
    def __init__(self, reply_to: str) -> None:
        super().__init__()
        self._reply_to = reply_to

    def action(self) -> None:
        item = self.pop_shared_job_queue(timeout=0.1)
        if item is None:
            item = self.pop_shared_queue(self.name)
        if item is None:
            return

        self.push_shared_queue(self._reply_to, (self.name, item * 2, os.getpid()))


Started = tuple[QueueProcessManager, list[DoublingWorker]]


@pytest.fixture
def started(forkserver: None) -> Iterator[Started]:
    manager = QueueProcessManager()
    workers = [DoublingWorker(reply_to=manager.name) for _ in range(WORKER_COUNT)]
    for worker in workers:
        manager.append(worker)

    manager.start()
    yield manager, workers

    manager.shutdown(timeout=10)

    if manager.is_alive():
        pytest.fail("manager thread did not stop within shutdown()")
    exitcodes = [worker.exitcode for worker in workers]
    if exitcodes != [0] * WORKER_COUNT:
        pytest.fail(f"workers did not stop cleanly within 10s: exitcodes={exitcodes}")


def _collect(manager: QueueProcessManager, count: int) -> list[Reply]:
    replies: list[Reply] = []
    for _ in range(count):
        reply = manager.pop_shared_queue(manager.name, timeout=10)
        assert reply is not None
        replies.append(reply)
    return replies


def test_shared_jobs_are_handled_in_child_processes(started: Started):
    manager, _ = started
    values = list(range(10))
    for value in values:
        manager.push_shared_job_queue(value)

    replies = _collect(manager, len(values))

    assert sorted(doubled for _, doubled, _ in replies) == [v * 2 for v in values]
    assert os.getpid() not in {pid for _, _, pid in replies}


def test_named_queue_reaches_only_its_worker(started: Started):
    manager, workers = started
    sent = {worker.name: index for index, worker in enumerate(workers)}
    for name, value in sent.items():
        manager.push_shared_queue(name, value)

    replies = _collect(manager, len(workers))

    assert {name: doubled // 2 for name, doubled, _ in replies} == sent


def test_stop_ends_manager_and_workers(started: Started):
    manager, workers = started

    manager.stop()
    manager.join(timeout=10)

    assert not manager.is_alive()
    assert [w.exitcode for w in workers] == [0] * WORKER_COUNT


def test_shutdown_stops_running_manager_and_workers(started: Started):
    manager, workers = started

    manager.shutdown(timeout=10)

    assert not manager.is_alive()
    assert [w.exitcode for w in workers] == [0] * WORKER_COUNT
