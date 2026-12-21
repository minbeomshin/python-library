import os
from collections.abc import Iterator
from configparser import MissingSectionHeaderError
from pathlib import Path

import pytest

from python_library.configure.app_config import AppConfig


class _HostConfig(AppConfig):
    project_name: str
    load_count: int = 0

    def _on_config_loaded(self) -> None:
        self.project_name = self.get_config("COMMON", "ProjectName")
        self.load_count += 1


@pytest.fixture(autouse=True)
def fresh_configs(monkeypatch) -> Iterator[None]:
    classes = (AppConfig, _HostConfig)
    for cls in classes:
        # 테스트가 바꾼 CONFIG_PATH를 끝나면 되돌린다 (상속받던 속성이면 지운다)
        monkeypatch.setattr(cls, "CONFIG_PATH", cls.CONFIG_PATH)
        cls.reset()
    yield
    for cls in classes:
        cls.reset()


def _write_conf(path: Path, project_name: str) -> str:
    path.write_text(f"[COMMON]\nProjectName = {project_name}\n")
    return str(path)


def test_set_config_reloads_existing_instance(tmp_path):
    a_conf = _write_conf(tmp_path / "a.conf", "A")
    b_conf = _write_conf(tmp_path / "b.conf", "B")

    AppConfig.set_config(a_conf)
    inst = AppConfig.instance()
    assert inst.get_config("COMMON", "ProjectName") == "A"

    AppConfig.set_config(b_conf)

    assert inst.get_config("COMMON", "ProjectName") == "B"
    assert AppConfig.instance().get_config("COMMON", "ProjectName") == "B"


def test_set_config_refreshes_subclass_attributes(tmp_path):
    a_conf = _write_conf(tmp_path / "a.conf", "A")
    b_conf = _write_conf(tmp_path / "b.conf", "B")

    _HostConfig.set_config(a_conf)
    inst = _HostConfig.instance()
    assert inst.project_name == "A"

    _HostConfig.set_config(b_conf)

    assert inst.project_name == "B"


def test_set_config_without_instance_defers_creation_and_loads_once(tmp_path):
    a_conf = _write_conf(tmp_path / "a.conf", "A")

    _HostConfig.set_config(a_conf)
    assert not _HostConfig.has_instance()

    assert _HostConfig.instance().load_count == 1


def test_set_config_missing_file_keeps_existing_config(tmp_path):
    a_conf = _write_conf(tmp_path / "a.conf", "A")
    AppConfig.set_config(a_conf)
    inst = AppConfig.instance()

    with pytest.raises(FileNotFoundError):
        AppConfig.set_config(str(tmp_path / "missing.conf"))

    assert AppConfig.CONFIG_PATH == a_conf
    assert inst.get_config("COMMON", "ProjectName") == "A"


@pytest.mark.skipif(
    not hasattr(os, "geteuid") or os.geteuid() == 0,
    reason="root는 권한 비트와 관계없이 파일을 읽을 수 있다",
)
def test_set_config_unreadable_file_keeps_existing_config(tmp_path):
    a_conf = _write_conf(tmp_path / "a.conf", "A")
    locked_conf = Path(_write_conf(tmp_path / "locked.conf", "B"))
    locked_conf.chmod(0o000)
    AppConfig.set_config(a_conf)
    inst = AppConfig.instance()

    with pytest.raises(PermissionError):
        AppConfig.set_config(str(locked_conf))

    assert AppConfig.CONFIG_PATH == a_conf
    assert inst.get_config("COMMON", "ProjectName") == "A"


def test_set_config_invalid_file_keeps_existing_config(tmp_path):
    a_conf = _write_conf(tmp_path / "a.conf", "A")
    bad_conf = tmp_path / "bad.conf"
    bad_conf.write_text("ProjectName = B\n")
    AppConfig.set_config(a_conf)
    inst = AppConfig.instance()

    with pytest.raises(MissingSectionHeaderError):
        AppConfig.set_config(str(bad_conf))

    assert AppConfig.CONFIG_PATH == a_conf
    assert inst.get_config("COMMON", "ProjectName") == "A"
