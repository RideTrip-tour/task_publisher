from .connectors import BaseConnector, PublishResult


class BaseTaskPublisher:
    """Фасад для публикации задач."""

    def __init__(self, connector: BaseConnector):
        self._connector = connector

    async def _publish(
        self,
        queue: str,
        task_name: str,
        args: list | None = None,
        kwargs: dict | None = None,
        countdown: int | None = None,
        request_id: str | None = None,
    ) -> PublishResult:
        return await self._connector.publish(
            queue=queue,
            task_name=task_name,
            args=args,
            kwargs=kwargs,
            countdown=countdown,
            request_id=request_id,
        )

    def get_task_status(self, task_id: str) -> dict:
        return self._connector.get_task_status(task_id)
