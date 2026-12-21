# configure

conf 형식의 설정 파일을 로드하고 제공하는 패키지.

## 클래스 구조

```
Singleton
└── AppConfig               # 애플리케이션 설정 관리자

ConfigUtils                 # configparser 래핑 유틸리티
```

---

## 설정 파일 형식

`configparser` 표준 라이브러리를 사용해 conf 파일을 파싱한다.
섹션명이 `title1`(카테고리), 키가 `title2`(설정 키)에 해당한다.

```conf
[COMMON]
ProjectName = python-library
ThreadCount = 20
LocalDownloadPath = /
VolumesPlaceHolder = data1 | data2 | data3

[S3]
SrcBucketName = my-bucket
SrcRootPath = Proteomics/astral_data/
```

### 리스트 값 지원

`|` 구분자로 여러 값을 나열하면 자동으로 `list`로 파싱된다.
단일 값은 `str`로 반환된다.

```
VolumesPlaceHolder = data1 | data2 | data3
→ ["data1", "data2", "data3"]

ProjectName = python-library
→ "python-library"
```

---

## 사용법

### 초기화

`instance()` 호출 전 반드시 `set_config()`로 경로를 지정해야 한다.

```python
from python_library.configure.app_config import AppConfig

AppConfig.set_config("./config/application.conf")
```

### 값 조회

```python
# 특정 값 조회
project_name = AppConfig.instance().get_config("COMMON", "ProjectName")  # "python-library"

# 섹션 전체 조회
s3_config = AppConfig.instance().get_config("S3")  # {"srcbucketname": "my-bucket", ...}

# 전체 설정 조회
all_config = AppConfig.instance().get_config()
```

### 하위 클래스에서 값을 속성으로 둘 때

config에서 꺼낸 값을 속성으로 두려면 `__init__`이 아니라 `_on_config_loaded()`에서 채운다.
이 메서드는 처음 만들 때와, 인스턴스가 있는 상태에서 `set_config()`로 다시 읽을 때 한 번씩 불리므로, 속성이 `get_config()`와 같은 값을 유지한다.
`__init__`에서 채우면 `set_config()`로 다시 읽어도 속성은 처음 값으로 남는다.

```python
class ProjectConfig(AppConfig):
    project_name: str

    def _on_config_loaded(self) -> None:
        self.project_name = self.get_config("COMMON", "ProjectName")
```

- `_on_config_loaded()`는 `super().__init__()` 안에서 불린다. 여기서 쓰는 값(환경 변수 등)은 그 안에서 읽거나 `super().__init__()` 전에 준비한다.
- 여기서 예외가 나면 `config`는 이미 새 값이고 속성은 일부만 바뀐 상태로 남는다.

### COMMON 섹션

`COMMON` 섹션의 값은 어느 `title1`으로 조회해도 항상 함께 포함된다.
공통 설정(프로젝트명, 스레드 수 등)을 넣는 용도로 사용한다.

---

## 설계 의도

- `Singleton`을 상속하므로 앱 전체에서 설정 인스턴스가 하나만 존재한다.
- `set_config(config_path)`는 경로를 변경하고 이미 만든 인스턴스의 설정까지 다시 로드하므로, 테스트 등에서 설정 파일을 교체할 수 있다. 인스턴스가 없으면 경로만 바꾸고, 생성은 첫 `instance()` 호출에 맡긴다.
- 파일을 읽지 못하거나(없음·권한 없음 등) 파싱에 실패하면 인스턴스가 있든 없든 `set_config()`에서 예외를 내고, 기존 경로와 설정을 그대로 둔다.
- 싱글턴 인스턴스는 클래스마다 따로 있다. `set_config()`는 `instance()`를 부르는 그 클래스에 부른다. `ProjectConfig.instance()`를 쓰면서 `AppConfig.set_config()`를 부르면 `ProjectConfig` 인스턴스는 다시 로드되지 않는다.
- `instance()` 호출 전에 `set_config()`가 반드시 선행되어야 한다.
