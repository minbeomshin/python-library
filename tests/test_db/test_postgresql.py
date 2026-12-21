from datetime import datetime

import pytest

# psycopg는 postgres extra라 설치되지 않았으면 수집 오류 대신 skip한다
pytest.importorskip("psycopg")

from python_library.db.postgresql.postgresql_db_factory import (
    PostgresqlDBFactory,  # noqa: E402
)
from python_library.db.postgresql.postgresql_db_info_factory import (  # noqa: E402
    PostgresqlDBInfoFactory,
)


@pytest.fixture
def db(pg_conn_info):
    db_factory = PostgresqlDBFactory(
        PostgresqlDBInfoFactory(
            pg_conn_info.url, pg_conn_info.user_name, pg_conn_info.password
        )
    )
    db = db_factory.create_db()
    db.connect()
    yield db
    try:
        db.rollback()
    finally:
        db.disconnect()


def test_execute_query(db):
    db_rows = db.execute_query("SELECT now() AS update_time")

    assert len(db_rows) == 1
    assert isinstance(db_rows[0].get_as("update_time", datetime), datetime)


def test_execute_update(db):
    # search_path에서 pg_temp가 public 뒤에 오면 이름만으로는 실제 project 테이블이 잡히므로 스키마를 붙인다
    db.execute_update("CREATE TEMP TABLE project (id int, remarks text)")
    db.execute_update("INSERT INTO pg_temp.project VALUES (2, 'test2')")

    db.execute_update(
        "UPDATE pg_temp.project SET remarks = 'test3' WHERE id = %s", (2,)
    )
    db.commit()

    db_rows = db.execute_query(
        "SELECT remarks FROM pg_temp.project WHERE id = %s", (2,)
    )
    assert [row.get("remarks") for row in db_rows] == ["test3"]


def test_execute_query_with_params(db):
    db_rows = db.execute_query("SELECT %s::text AS name", ("lcms",))

    assert [row.get("name") for row in db_rows] == ["lcms"]
