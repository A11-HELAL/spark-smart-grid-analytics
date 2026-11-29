import pytest

from src.spark_config import get_spark_session


@pytest.fixture(scope="session")
def spark():
    session = get_spark_session("tests", is_local_test=True)
    yield session
    session.stop()
