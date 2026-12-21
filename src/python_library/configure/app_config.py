from typing import Any, ClassVar

from python_library.configure.config_utils import ConfigUtils
from python_library.singleton.singleton import Singleton


class AppConfig(Singleton):
    DELIM_CHAR: ClassVar[str] = "|"
    CONFIG_PATH: ClassVar[str | None] = None

    def __init__(self):
        self._apply(self.__pre_treatment(self.CONFIG_PATH))

    @classmethod
    def set_config(cls, config_path: str):
        """
        설정 파일 경로를 바꾸고, 이미 만든 인스턴스가 있으면 config 를 다시 로드한다.
        인스턴스가 없으면 경로만 바꾸고, 생성은 첫 instance() 호출에 맡긴다.
        파일을 읽지 못하거나 파싱에 실패하면 예외를 내고 기존 경로와 config는 그대로 둔다.
        인스턴스는 클래스마다 따로 있으므로 instance()를 부르는 그 클래스에 부른다.
        """
        # 인스턴스가 없어도 먼저 파싱해, 잘못된 파일을 첫 instance()가 아니라 여기서 알린다
        config = cls.__pre_treatment(config_path)
        cls.CONFIG_PATH = config_path
        if cls.has_instance():
            cls.instance()._apply(config)

    def _apply(self, config: dict) -> None:
        self.config = config
        self._on_config_loaded()

    def _on_config_loaded(self) -> None:
        """
        처음 만들 때와, 인스턴스가 있는 상태에서 set_config()를 부를 때 config를 읽은 직후 한 번씩 불린다.
        config에서 꺼낸 값을 속성으로 두는 하위 클래스는 __init__ 대신 여기서 채운다.
        super().__init__() 안에서 불리므로, 여기서 쓰는 값은 그 전에 준비돼 있어야 한다.
        여기서 예외가 나면 config는 이미 새 값이고 속성은 일부만 바뀐 상태로 남는다.
        """

    @classmethod
    def __pre_treatment(cls, config_path: str | None) -> dict:
        config = ConfigUtils.config_parser(config_file=config_path)
        tmp_config = dict()
        for key, value in config.items():
            tmp = value
            if value[0] == "[":
                tmp = tmp[1:]
            if value[-1] == "]":
                tmp = tmp[0:-1]

            value = list(s.strip() for s in tmp.split(cls.DELIM_CHAR))

            if len(value) == 1:
                tmp_config[key] = value[0]
            else:
                tmp_config[key] = value

        return tmp_config

    def __get_config_from_title(self, _title) -> dict:
        new_config = dict()
        for k, v in self.config.items():
            if k[0] == _title or k[0] == "COMMON":
                new_config[k[1]] = v

        return new_config

    def get_config(self, title1=None, title2=None) -> Any:
        if title1 is None:
            return self.config
        elif title1 is not None and title2 is None:
            return self.__get_config_from_title(title1)
        elif title1 is not None and title2 is not None:
            return self.get_value(title1, title2)

    def get_value(self, _title1, _title2) -> str | list[str]:
        return self.get_config(_title1)[_title2.lower()]
