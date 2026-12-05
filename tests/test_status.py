import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from celery import Celery

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.task_publisher.status import (
    get_task_status_async,
    get_task_status_sync,
)


@pytest.fixture
def mock_celery_app():
    app = MagicMock(spec=Celery)

    mock_inspect = MagicMock()
    mock_inspect.active.return_value = {"worker1": [{"id": "task-1"}]}
    mock_inspect.reserved.return_value = {"worker1": [{"id": "task-2"}]}
    mock_inspect.scheduled.return_value = {"worker1": [{"id": "task-3"}]}

    app.control.inspect.return_value = mock_inspect

    return app


def test_get_celery_task_status_sync_success(mock_celery_app):
    result = get_task_status_sync(mock_celery_app, timeout=2.0)

    assert "active" in result
    assert "reserved" in result
    assert "scheduled" in result

    assert result["active"] == {"worker1": [{"id": "task-1"}]}
    assert result["reserved"] == {"worker1": [{"id": "task-2"}]}
    assert result["scheduled"] == {"worker1": [{"id": "task-3"}]}

    mock_celery_app.control.inspect.assert_called_once_with(timeout=2.0)


def test_get_celery_task_status_sync_handles_none(mock_celery_app):
    mock_celery_app.control.inspect.return_value.active.return_value = None
    mock_celery_app.control.inspect.return_value.reserved.return_value = None
    mock_celery_app.control.inspect.return_value.scheduled.return_value = None

    result = get_task_status_sync(mock_celery_app)

    assert result["active"] == {}
    assert result["reserved"] == {}
    assert result["scheduled"] == {}


@pytest.mark.asyncio
async def test_get_celery_task_status_async_success(mock_celery_app):
    result = await get_task_status_async(mock_celery_app, timeout=1.5)

    assert result["active"] == {"worker1": [{"id": "task-1"}]}
    assert result["reserved"] == {"worker1": [{"id": "task-2"}]}
    assert result["scheduled"] == {"worker1": [{"id": "task-3"}]}

    mock_celery_app.control.inspect.assert_called_once_with(timeout=1.5)
