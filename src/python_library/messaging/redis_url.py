from collections.abc import Collection
from typing import ClassVar
from urllib.parse import parse_qsl, urlencode


class RedisUrl:
    """redis-py ``Redis.from_url``에 넘길 URL을 다룬다."""

    # urlsplit(redis-py도 쓴다)이 URL을 나누기 전에 지우는 문자들. 환경 변수나 Secret 끝에 붙은 줄바꿈이 옵션 값에 들어가지 않게 같은 규칙을 따른다.
    _LEADING_CHARS_TO_STRIP: ClassVar[str] = "".join(map(chr, range(0x21)))
    _CHARS_TO_REMOVE: ClassVar[tuple[str, ...]] = ("\t", "\r", "\n")

    @classmethod
    def without_options(cls, url: str, names: Collection[str]) -> str:
        """URL 쿼리에서 ``names``에 든 옵션을 뺀 URL을 돌려준다.

        redis-py는 URL 쿼리의 옵션을 ``from_url``의 인자보다 나중에 적용하므로, 인자로 강제하려는 옵션은 URL에서 먼저 빼야 한다.
        """
        # urlsplit/urlunsplit으로 다시 조립하면 unix:///path가 unix:/path로 바뀌어 redis-py가 거부하므로 쿼리만 바꾼다.
        # fragment는 redis-py(urlsplit)도 버리므로 먼저 떼어 낸다. 남겨 두면 마지막 쿼리 값에 붙는다.
        url = url.lstrip(cls._LEADING_CHARS_TO_STRIP)
        for char in cls._CHARS_TO_REMOVE:
            url = url.replace(char, "")
        base, _, query_string = url.partition("#")[0].partition("?")
        query = [
            (name, value)
            for name, value in parse_qsl(query_string, keep_blank_values=True)
            if name not in names
        ]
        return f"{base}?{urlencode(query)}" if query else base
