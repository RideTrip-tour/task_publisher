import asyncio
import logging
from typing import Protocol

from celery import Celery
from pydantic import BaseModel, ConfigDict

logger = logging.getLogger(__name__)


def _get_request_id(args, kwargs) -> str | None:
    request_id = None
    if kwargs and isinstance(kwargs.get("request_data"), dict):
        request_id = kwargs["request_data"].get("request_id")
    if not request_id and args and isinstance(args[0], dict):
        request_id = args[0].get("request_id")
    return request_id


class PublishResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    task_id: str
    request_id: str | None = None


class BaseConnector(Protocol):
    async def publish(
        self,
        queue: str,
        task_name: str,
        args: list | None = None,
        kwargs: dict | None = None,
        countdown: int | None = None,
    ) -> PublishResult: ...

    async def revoke(self, task_id: str) -> None: ...


class CeleryConnector:
    def __init__(self, producer: Celery, require_request_id: bool = False):
        self._producer = producer
        self._require_request_id = require_request_id

    async def publish(
        self,
        queue: str,
        task_name: str,
        args: list | None = None,
        kwargs: dict | None = None,
        countdown: int | None = None,
    ) -> PublishResult:
        args = args or []
        kwargs = kwargs or {}

        request_id = _get_request_id(args, kwargs)
        if self._require_request_id and not request_id:
            raise ValueError("request_id is required")

        send_kwargs = {
            "args": args,
            "kwargs": kwargs,
            "queue": queue,
            "countdown": countdown,
        }
        if request_id:
            send_kwargs["task_id"] = request_id
        try:
            result = await asyncio.to_thread(
                self._producer.send_task, task_name, **send_kwargs
            )
            return PublishResult(task_id=str(result.id), request_id=request_id)
        except Exception:
            logger.exception(
                "Failed to publish %s to queue %s with request_id %s",
                task_name,
                queue,
                request_id,
            )
            raise

    async def revoke(self, task_id: str) -> None:
        try:
            await asyncio.to_thread(
                self._producer.control.revoke,
                task_id,
            )
        except Exception:
            logger.exception(
                "Failed to revoke Celery task: %s",
                task_id,
            )
            raise
