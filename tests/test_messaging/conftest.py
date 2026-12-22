import importlib.util
import os
import time
import uuid
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import timedelta

import pytest

# pytest는 test로 시작하는 폴더의 conftest를 수집 전에 미리 import한다. messaging extra 없이 설치해
# 의존성이 없을 때 여기서 import가 실패하면 전체 테스트가 멈추므로, 이 폴더의 테스트 모듈은 import하지 않고 skipped로 보고한다.
if any(importlib.util.find_spec(name) is None for name in ("pydantic", "redis")):

    class _SkippedModule(pytest.Module):
        def collect(self):
            pytest.skip(
                "missing pydantic or redis (uv sync --extra messaging)",
                allow_module_level=True,
            )

    def pytest_pycollect_makemodule(module_path, parent):
        return _SkippedModule.from_parent(parent, path=module_path)

else:
    from pydantic import BaseModel
    from redis import Redis

    from python_library.messaging.protocol import E_MESSAGE_KIND, Envelope, Message
    from python_library.messaging.store import (
        InMemoryStateStore,
        IStateStore,
        RedisStateStore,
    )
    from python_library.messaging.transport import (
        InMemoryStreamClient,
        InMemoryTransportInfoFactory,
        ITransport,
        LocalBusServer,
        LocalStreamClient,
        RedisStreamClient,
        RedisStreamTransportInfoFactory,
        TransportFactory,
    )

    class Greeting(BaseModel):
        text: str

    def _make_message(
        text: str = "hello", kind: E_MESSAGE_KIND = E_MESSAGE_KIND.COMMAND
    ) -> Message[Greeting]:
        envelope = Envelope.new("test.greeting", 1, kind, "tester/host-a/0")
        return Message(envelope=envelope, payload=Greeting(text=text))

    @pytest.fixture
    def make_message() -> Callable[..., Message[Greeting]]:
        return _make_message

    class FakeClock:
        def __init__(self) -> None:
            self.now = 0.0

        def __call__(self) -> float:
            return self.now

    @dataclass(frozen=True)
    class TransportHarness:
        make: Callable[..., ITransport]
        pass_claim_idle: Callable[[], None]
        send_raw: Callable[[str, Mapping[str, str]], None]
        read_raw: Callable[[str], list[dict[str, str]]]
        close: Callable[[], None]

    def _in_memory_harness() -> TransportHarness:
        clock = FakeClock()
        client = InMemoryStreamClient(clock)
        info_factory = InMemoryTransportInfoFactory(client)
        default_claim_idle = timedelta(seconds=30)
        longest_claim_idle = default_claim_idle

        def make(
            consumer: str,
            claim_idle: timedelta = default_claim_idle,
            max_deliveries: int | None = None,
        ) -> ITransport:
            nonlocal longest_claim_idle
            longest_claim_idle = max(longest_claim_idle, claim_idle)
            factory = TransportFactory(info_factory, claim_idle, max_deliveries)
            return factory.create_transport(consumer)

        def pass_claim_idle() -> None:
            clock.now += longest_claim_idle.total_seconds()

        return TransportHarness(
            make=make,
            pass_claim_idle=pass_claim_idle,
            send_raw=client.append,
            read_raw=client.entries,
            close=lambda: None,
        )

    # 실제 시간이 지나야 넘겨받으므로 짧게 둔다. 테스트의 각 단계가 이 시간 안에 끝나야 의도하지 않은 넘겨받기가 없다.
    REDIS_TEST_CLAIM_IDLE = timedelta(milliseconds=300)
    # Redis 서버 시계와 이 프로세스의 sleep이 어긋나도 claim_idle을 확실히 넘기도록 더 기다린다.
    REDIS_CLAIM_IDLE_MARGIN = timedelta(milliseconds=50)
    # 넘겨받기를 끄려고 아주 긴 claim_idle을 쓰는 테스트가 있다. 그 값까지 실제로 기다릴 수는 없으므로 pass_claim_idle에서 뺀다.
    REDIS_MAX_PASSABLE_CLAIM_IDLE = timedelta(seconds=10)

    @pytest.fixture
    def redis_url() -> str:
        url = os.environ.get("REDIS_URL")
        if not url:
            pytest.skip("REDIS_URL is not set")
        return url

    def _new_redis_prefix() -> str:
        return f"python-library-test:{uuid.uuid4().hex}:"

    def _delete_keys(url: str, prefix: str) -> None:
        # 상태 저장소 테스트가 UTF-8이 아닌 키도 남기므로 키를 디코딩하지 않고 지운다.
        with Redis.from_url(url) as redis:
            for key in redis.scan_iter(match=f"{prefix}*"):
                redis.delete(key)

    @pytest.fixture
    def redis_prefix(redis_url: str) -> Iterator[str]:
        """테스트마다 다른 키 접두사. 테스트가 끝나면 그 접두사의 키를 지운다."""
        prefix = _new_redis_prefix()
        yield prefix
        _delete_keys(redis_url, prefix)

    @pytest.fixture
    def redis_client(redis_url: str, redis_prefix: str) -> Iterator[RedisStreamClient]:
        client = RedisStreamClient.from_url(redis_url, key_prefix=redis_prefix)
        yield client
        client.close()

    def _redis_harness(url: str) -> TransportHarness:
        prefix = _new_redis_prefix()
        client = RedisStreamClient.from_url(url, key_prefix=prefix)
        info_factory = RedisStreamTransportInfoFactory(client)
        longest_claim_idle = REDIS_TEST_CLAIM_IDLE

        def make(
            consumer: str,
            claim_idle: timedelta = REDIS_TEST_CLAIM_IDLE,
            max_deliveries: int | None = None,
        ) -> ITransport:
            nonlocal longest_claim_idle
            if claim_idle <= REDIS_MAX_PASSABLE_CLAIM_IDLE:
                longest_claim_idle = max(longest_claim_idle, claim_idle)
            factory = TransportFactory(info_factory, claim_idle, max_deliveries)
            return factory.create_transport(consumer)

        def pass_claim_idle() -> None:
            # PEL 전체를 훑는 일은 주소·그룹마다 확인 주기에 한 번이라, claim_idle이 지난 뒤에도 한 주기만큼 늦게 넘겨받을 수 있다.
            check_interval = min(
                longest_claim_idle, RedisStreamClient.CLAIM_CHECK_INTERVAL
            )
            time.sleep(
                (
                    longest_claim_idle + check_interval + REDIS_CLAIM_IDLE_MARGIN
                ).total_seconds()
            )

        def close() -> None:
            _delete_keys(url, prefix)
            client.close()

        return TransportHarness(
            make=make,
            pass_claim_idle=pass_claim_idle,
            send_raw=client.append,
            read_raw=client.entries,
            close=close,
        )

    # Redis 하네스처럼 실제 시간이 지나야 넘겨받는다.
    LOCAL_TEST_CLAIM_IDLE = timedelta(milliseconds=300)
    # 서버 프로세스의 시계와 이 프로세스의 sleep이 어긋나도 claim_idle을 확실히 넘기도록 더 기다린다.
    LOCAL_CLAIM_IDLE_MARGIN = timedelta(milliseconds=50)

    def _local_harness() -> TransportHarness:
        server = LocalBusServer()
        server.start()
        info_factory = server.info_factory()
        raw_client = info_factory.create_stream_client()
        assert isinstance(raw_client, LocalStreamClient)
        longest_claim_idle = LOCAL_TEST_CLAIM_IDLE

        def make(
            consumer: str,
            claim_idle: timedelta = LOCAL_TEST_CLAIM_IDLE,
            max_deliveries: int | None = None,
        ) -> ITransport:
            nonlocal longest_claim_idle
            # Redis 하네스와 같은 이유로 넘겨받기를 끄려는 아주 긴 claim_idle은 기다리지 않는다.
            if claim_idle <= REDIS_MAX_PASSABLE_CLAIM_IDLE:
                longest_claim_idle = max(longest_claim_idle, claim_idle)
            factory = TransportFactory(info_factory, claim_idle, max_deliveries)
            return factory.create_transport(consumer)

        def pass_claim_idle() -> None:
            time.sleep((longest_claim_idle + LOCAL_CLAIM_IDLE_MARGIN).total_seconds())

        return TransportHarness(
            make=make,
            pass_claim_idle=pass_claim_idle,
            send_raw=raw_client.append,
            read_raw=raw_client.entries,
            close=server.shutdown,
        )

    @pytest.fixture(params=["in_memory", "redis", "local"])
    def harness(request: pytest.FixtureRequest) -> Iterator[TransportHarness]:
        factories = {
            "in_memory": _in_memory_harness,
            "redis": lambda: _redis_harness(request.getfixturevalue("redis_url")),
            "local": _local_harness,
        }
        harness = factories[request.param]()
        yield harness
        harness.close()

    @dataclass(frozen=True)
    class StateStoreHarness:
        store: IStateStore
        # 만료를 확인할 때 쓰는 TTL. Redis는 실제로 기다리므로 짧다.
        short_ttl: timedelta
        pass_ttl: Callable[[timedelta], None]
        close: Callable[[], None]

    def _in_memory_state_store_harness() -> StateStoreHarness:
        clock = FakeClock()

        def pass_ttl(ttl: timedelta) -> None:
            clock.now += ttl.total_seconds()

        return StateStoreHarness(
            store=InMemoryStateStore(clock),
            short_ttl=timedelta(seconds=30),
            pass_ttl=pass_ttl,
            close=lambda: None,
        )

    # 테스트의 각 단계가 이 시간 안에 끝나야 의도하지 않은 만료가 없다.
    REDIS_TEST_SHORT_TTL = timedelta(milliseconds=300)
    # Redis 서버 시계와 이 프로세스의 sleep이 어긋나도 TTL을 확실히 넘기도록 더 기다린다.
    REDIS_TTL_MARGIN = timedelta(milliseconds=50)

    def _redis_state_store_harness(url: str) -> StateStoreHarness:
        prefix = _new_redis_prefix()
        store = RedisStateStore.from_url(url, key_prefix=prefix)

        def close() -> None:
            _delete_keys(url, prefix)
            store.close()

        return StateStoreHarness(
            store=store,
            short_ttl=REDIS_TEST_SHORT_TTL,
            pass_ttl=lambda ttl: time.sleep((ttl + REDIS_TTL_MARGIN).total_seconds()),
            close=close,
        )

    @pytest.fixture(params=["in_memory", "redis"])
    def state_store_harness(
        request: pytest.FixtureRequest,
    ) -> Iterator[StateStoreHarness]:
        factories = {
            "in_memory": _in_memory_state_store_harness,
            "redis": lambda: _redis_state_store_harness(
                request.getfixturevalue("redis_url")
            ),
        }
        harness = factories[request.param]()
        yield harness
        harness.close()
