import sys
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.task_publisher import BaseTaskPublisher, PublishResult


@pytest.fixture
def mock_connector():
    connector = AsyncMock()
    connector.publish.return_value = PublishResult(
        task_id="celery-uuid", request_id="req-1"
    )
    return connector


@pytest.mark.asyncio
async def test_base_publisher_delegates_to_connector(mock_connector):
    publisher = BaseTaskPublisher(connector=mock_connector)

    result = await publisher._publish(
        queue="pdf",
        task_name="generate_pdf",
        kwargs={"request_id": "req-1"},
    )

    assert result.task_id == "celery-uuid"
    mock_connector.publish.assert_called_once_with(
        queue="pdf",
        task_name="generate_pdf",
        args=None,
        kwargs={"request_id": "req-1"},
        countdown=None,
        request_id=None,
    )


@pytest.mark.asyncio
async def test_child_publisher_can_add_custom_methods(mock_connector):

    class MyPublisher(BaseTaskPublisher):
        async def my_custom_task(self, user_id: int):
            return await self._publish(
                queue="my_queue",
                task_name="my_task",
                args=None,
                kwargs={"request_data": {"user_id": user_id}},
            )

    publisher = MyPublisher(connector=mock_connector)
    result = await publisher.my_custom_task(user_id=42)

    assert result.request_id == "req-1"
    mock_connector.publish.assert_called_once_with(
        queue="my_queue",
        task_name="my_task",
        args=None,
        kwargs={"request_data": {"user_id": 42}},
        countdown=None,
        request_id=None,
    )
