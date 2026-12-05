import asyncio

from celery import Celery


def get_task_status_sync(celery_app: Celery, timeout: float = 0.1):
    """Синхронная версия (для скриптов, CLI и Celery-тасок)"""
    inspect = celery_app.control.inspect(timeout=timeout)
    return {
        "active": inspect.active() or {},
        "reserved": inspect.reserved() or {},
        "scheduled": inspect.scheduled() or {},
    }


async def get_task_status_async(celery_app: Celery, timeout: float = 1.0) -> dict:
    """Асинхронная версия (для FastAPI)."""
    return await asyncio.to_thread(get_task_status_sync, celery_app, timeout)
