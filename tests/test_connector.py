import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from celery import Celery

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.task_publisher import CeleryConnector, PublishResult
from src.task_publisher import connectors as connector_module


@pytest.fixture
def mock_producer():
    producer = MagicMock(spec=Celery)
    producer.send_task.return_value.id = "celery-task-uuid-123"
    return producer


@pytest.mark.asyncio
async def test_publish_success_with_request_id(mock_producer):
    connector = CeleryConnector(producer=mock_producer, require_request_id=True)

    result = await connector.publish(
        queue="pdf",
        task_name="generate_pdf",
        kwargs={"request_data": {"request_id": "req-1", "payload": {}}},
        request_id="req-1",
    )

    assert isinstance(result, PublishResult)
    assert result.task_id == "celery-task-uuid-123"
    assert result.request_id == "req-1"

    mock_producer.send_task.assert_called_once_with(
        "generate_pdf",
        args=[],
        kwargs={"request_data": {"request_id": "req-1", "payload": {}}},
        queue="pdf",
        countdown=None,
    )


@pytest.mark.asyncio
async def test_publish_raises_if_request_id_missing_but_required(mock_producer):
    connector = CeleryConnector(producer=mock_producer, require_request_id=True)

    with pytest.raises(ValueError, match="request_id is required"):
        await connector.publish(
            queue="pdf",
            task_name="generate_pdf",
            kwargs={"payload": {}},
        )

    mock_producer.send_task.assert_not_called()


@pytest.mark.asyncio
async def test_publish_works_without_request_id_if_not_required(mock_producer):
    connector = CeleryConnector(producer=mock_producer, require_request_id=False)

    result = await connector.publish(
        queue="auth",
        task_name="soft_delete",
        kwargs={"user_id": 42},
    )

    assert result.request_id is None
    assert result.task_id == "celery-task-uuid-123"

    mock_producer.send_task.assert_called_once_with(
        "soft_delete",
        args=[],
        kwargs={"user_id": 42},
        queue="auth",
        countdown=None,
    )


# @pytest.mark.asyncio
# async def test_publish_extracts_request_id_from_kwargs(mock_producer):
#     connector = CeleryConnector(producer=mock_producer, require_request_id=True)

#     result = await connector.publish(
#         queue="pdf",
#         task_name="generate_pdf",
#         kwargs={"request_data": {"request_id": "req-2"}},
#     )

#     assert result.request_id == "req-2"
#     mock_producer.send_task.assert_called_once_with(
#         "generate_pdf",
#         args=[],
#         kwargs={"request_data": {"request_id": "req-2"}},
#         queue="pdf",
#         task_id="req-2",
#         countdown=None,
#     )


@pytest.mark.asyncio
async def test_publish_propagates_send_task_exception(mock_producer):
    mock_producer.send_task.side_effect = RuntimeError("Redis down")
    connector = CeleryConnector(producer=mock_producer, require_request_id=True)

    with pytest.raises(RuntimeError, match="Redis down"):
        await connector.publish(
            queue="pdf",
            task_name="generate_pdf",
            args=[{"request_id": "req-1"}],
            request_id="req-1",
        )


def test_get_task_status_returns_ready_result(mock_producer, monkeypatch):
    celery_result = MagicMock()
    celery_result.state = "SUCCESS"
    celery_result.ready.return_value = True
    celery_result.successful.return_value = True
    celery_result.result = {"status": "completed"}
    async_result = MagicMock(return_value=celery_result)
    monkeypatch.setattr(connector_module, "AsyncResult", async_result)

    connector = CeleryConnector(producer=mock_producer)
    result = connector.get_task_status("task-123")

    assert result == {
        "task_id": "task-123",
        "state": "SUCCESS",
        "ready": True,
        "successful": True,
        "result": {"status": "completed"},
    }
    async_result.assert_called_once_with("task-123", app=mock_producer)
    celery_result.successful.assert_called_once_with()


def test_get_task_status_omits_outcome_for_pending_task(mock_producer, monkeypatch):
    celery_result = MagicMock()
    celery_result.state = "PENDING"
    celery_result.ready.return_value = False
    async_result = MagicMock(return_value=celery_result)
    monkeypatch.setattr(connector_module, "AsyncResult", async_result)

    connector = CeleryConnector(producer=mock_producer)
    result = connector.get_task_status("task-123")

    assert result == {
        "task_id": "task-123",
        "state": "PENDING",
        "ready": False,
        "successful": None,
        "result": None,
    }
    celery_result.successful.assert_not_called()
    assert "result" not in celery_result.method_calls
