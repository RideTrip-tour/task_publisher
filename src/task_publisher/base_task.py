import asyncio
import logging
from collections.abc import Callable
from typing import ClassVar

from celery import Task
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)


class BaseDatabaseTask(Task):
    """Базовый класс с настройками ретраев и логированием, общий для sync и async."""

    autoretry_for = (
        OperationalError,
        ConnectionError,
        TimeoutError,
        RedisConnectionError,
        RedisTimeoutError,
    )
    max_retries = 5
    retry_backoff = 5
    retry_backoff_max = 300
    retry_jitter = True

    def on_retry(self, exc, task_id, args, kwargs, einfo):
        logger.warning(
            "Task %s [%s] retrying. Attempt %s/%s. Error: %s",
            self.name,
            task_id,
            self.request.retries,
            self.max_retries,
            exc,
        )

    def on_failure(self, exc, task_id, args, kwargs, einfo):
        logger.error(
            "Task %s [%s] failed after %s retries. Error: %s",
            self.name,
            task_id,
            self.request.retries,
            exc,
            exc_info=(type(exc), exc, exc.__traceback__),
        )

    def on_success(self, retval, task_id, args, kwargs):
        logger.info("Task %s [%s] completed successfully", self.name, task_id)


class AsyncDatabaseTask(BaseDatabaseTask):
    """Для async-стека."""

    session_factory: ClassVar[Callable[[], AsyncSession] | None] = None

    def run(self, *args, **kwargs):

        return asyncio.run(self._execute(*args, **kwargs))

    async def _execute(self, *args, **kwargs):
        if not self.session_factory:
            raise RuntimeError("session_factory is not set")
        async with self.session_factory() as session:
            return await self.run_async(session, *args, **kwargs)

    async def run_async(self, db, *args, **kwargs):
        raise NotImplementedError


class SyncDatabaseTask(BaseDatabaseTask):
    """Для sync-стека."""

    session_factory: ClassVar[Callable[[], Session] | None] = None

    def run(self, *args, **kwargs):
        if not self.session_factory:
            raise RuntimeError("session_factory is not set")
        with self.session_factory() as session:
            return self.run_sync(session, *args, **kwargs)

    def run_sync(self, db, *args, **kwargs):
        raise NotImplementedError
