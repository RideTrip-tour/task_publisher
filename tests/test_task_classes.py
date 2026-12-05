import logging
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from celery.utils.threads import LocalStack

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.task_publisher import AsyncDatabaseTask, SyncDatabaseTask
from src.task_publisher.base_task import BaseDatabaseTask


class DummySyncTask(SyncDatabaseTask):
    name = "test.sync_task"

    def run_sync(self, db, value: int, multiplier: int = 1):
        return db.execute("SELECT 1") + (value * multiplier)


class DummyAsyncTask(AsyncDatabaseTask):
    name = "test.async_task"

    async def run_async(self, db, value: int):
        return await db.execute("SELECT 1") + value


class DummyTask(BaseDatabaseTask):
    name = "test.dummy"


@pytest.fixture
def mock_session_factory():
    mock_db = MagicMock()
    mock_db.execute.return_value = 10

    mock_session = MagicMock()
    mock_session.__enter__.return_value = mock_db
    mock_session.__exit__.return_value = None

    factory = MagicMock(return_value=mock_session)
    return factory, mock_db, mock_session


@pytest.fixture
def mock_async_session_factory():
    mock_db = AsyncMock()
    mock_db.execute.return_value = 10

    mock_async_session = AsyncMock()
    mock_async_session.__aenter__.return_value = mock_db
    mock_async_session.__aexit__.return_value = None

    factory = MagicMock(return_value=mock_async_session)
    return factory, mock_db, mock_async_session


def test_sync_task_opens_and_closes_session(mock_session_factory):
    factory, _, mock_session = mock_session_factory

    task = DummySyncTask()
    task.session_factory = factory

    result = task.run(value=5, multiplier=2)

    factory.assert_called_once()
    assert result == 20
    mock_session.__exit__.assert_called_once()


def test_sync_task_raises_if_no_session_factory():
    task = DummySyncTask()

    with pytest.raises(RuntimeError, match="session_factory is not set"):
        task.run(value=5)


def test_async_task_opens_and_closes_session(mock_async_session_factory):
    factory, _, mock_async_session = mock_async_session_factory

    task = DummyAsyncTask()
    task.session_factory = factory

    result = task.run(value=5)

    factory.assert_called_once()
    assert result == 15
    mock_async_session.__aexit__.assert_called_once()


def test_async_task_raises_if_no_session_factory():
    task = DummyAsyncTask()

    with pytest.raises(RuntimeError, match="session_factory is not set"):
        task.run(value=5)


def test_on_retry_logs_warning(caplog):
    caplog.set_level(logging.WARNING)
    task = DummyTask()

    task.request_stack = LocalStack()
    task.request_stack.push(MagicMock(retries=2))

    task.on_retry(
        exc=Exception("DB timeout"),
        task_id="abc-123",
        args=(),
        kwargs={},
        einfo=None,
    )

    assert "test.dummy" in caplog.text
    assert "abc-123" in caplog.text
    assert "retrying" in caplog.text
    assert "Attempt 2/5" in caplog.text


def test_on_failure_logs_error(caplog):
    caplog.set_level(logging.ERROR)
    task = DummyTask()

    task.request_stack = LocalStack()
    task.request_stack.push(MagicMock(retries=5))

    exc = ValueError("Bad data")
    task.on_failure(
        exc=exc,
        task_id="abc-123",
        args=(),
        kwargs={},
        einfo=None,
    )

    assert "test.dummy" in caplog.text
    assert "failed after 5 retries" in caplog.text
    assert "Bad data" in caplog.text


def test_on_success_logs_info(caplog):
    caplog.set_level(logging.INFO)
    task = DummyTask()

    task.on_success(
        retval={"status": "completed"},
        task_id="abc-123",
        args=(),
        kwargs={},
    )

    assert "test.dummy" in caplog.text
    assert "abc-123" in caplog.text
    assert "completed successfully" in caplog.text
