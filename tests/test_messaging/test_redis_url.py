import pytest

from python_library.messaging.redis_url import RedisUrl


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("unix:///tmp/redis.sock?db=2&protocol=3", "unix:///tmp/redis.sock?db=2"),
        ("redis://localhost:6379/0?protocol=3", "redis://localhost:6379/0"),
        ("redis://localhost:6379/0?db=1#fragment", "redis://localhost:6379/0?db=1"),
        (
            "redis://user:p%40ss@localhost:6379/0?socket_timeout=2",
            "redis://user:p%40ss@localhost:6379/0?socket_timeout=2",
        ),
        (
            " redis://localhost:6379/0?client_name=worker\n",
            "redis://localhost:6379/0?client_name=worker",
        ),
        (
            "redis://localhost:6379/0?client_name=wor\tker\r\n",
            "redis://localhost:6379/0?client_name=worker",
        ),
    ],
    ids=[
        "unix-socket",
        "only-removed-option",
        "fragment",
        "keeps-userinfo",
        "trailing-newline",
        "tab-and-crlf",
    ],
)
def test_without_options_changes_only_query(url, expected):
    assert RedisUrl.without_options(url, {"protocol"}) == expected
