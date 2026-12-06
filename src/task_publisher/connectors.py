import asyncio
import logging
from collections.abc import Callable
from typing import Protocol

from celery import Celery
from celery.result import AsyncResult
from pydantic import BaseModel, ConfigDict

logger = logging.getLogger(__name__)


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
        request_id: str | None = None,
    ) -> PublishResult: ...

    async def revoke(self, task_id: str) -> None: ...

    def get_task_status(self, task_id: str) -> dict: ...


class CeleryConnector:
    def __init__(
        self,
        producer: Celery,
        require_request_id: bool = False,
        clean_kwargs: Callable[[dict], dict] | None = None,
    ):
        self._producer = producer
        self._require_request_id = require_request_id
        self._clean_kwargs = clean_kwargs

    async def publish(
        self,
        queue: str,
        task_name: str,
        args: list | None = None,
        kwargs: dict | None = None,
        countdown: int | None = None,
        request_id: str | None = None,
    ) -> PublishResult:
        args = args or []
        kwargs = kwargs or {}

        if self._require_request_id and not request_id:
            raise ValueError("request_id is required")

        if self._clean_kwargs:
            kwargs = self._clean_kwargs(kwargs)

        send_kwargs = {
            "args": args,
            "kwargs": kwargs,
            "queue": queue,
            "countdown": countdown,
        }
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

    def get_task_status(self, task_id: str) -> dict:
        result = AsyncResult(task_id, app=self._producer)
        return {
            "task_id": task_id,
            "state": result.state,
            "ready": result.ready(),
            "successful": result.successful() if result.ready() else None,
            "result": result.result if result.ready() else None,
        }
