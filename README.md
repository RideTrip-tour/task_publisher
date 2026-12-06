# task_publisher
Общая библиотека для публикации задач в Celery с поддержкой идемпотентности и опциональной валидацией `request_id`.

Используется паттерн `Protocol`, библиотека позволяет легко заменить Celery на другой брокер (Kafka, RabbitMQ) без изменения бизнес-логики.

## Установка
```bash
# в requirements.txt

task_publisher @ git+ssh:://github.com/RideTrip-tour/task_publisher.git@<commit_hash>
```

## Быстрый старт
### 1. Создать коннектор
```python
from celery import Celery
from task_publisher import CeleryConnector, BaseTaskPublisher

celery_app = Celery("my_service", broker="redis://localhost:6379/0")

# require_request_id=True — коннектор будет падать, если в задаче нет request_id
connector = CeleryConnector(producer=celery_app, require_request_id=True)
```
### 2. Создать свой фасад
```python
class MyTaskPublisher(BaseTaskPublisher):
    async def generate_pdf(self, request_id: str, payload: dict):
        return await self._publish(
            queue="pdf",
            task_name="generate_pdf",
            kwargs={"request_id": request_id, "request_data": request_data},
            request_id=request_id,  # не обязательный параметр
        )


publisher = MyTaskPublisher(connector=connector)
```
### 3. Отправить задачу
```python
result = await publisher.generate_pdf(
    request_id="abc-123",
    payload={"route": {"from_place": "Moscow"}},
)
print(result.task_id)  # Celery UUID
print(result.request_id)  # abc-123
```

## API
### `CeleryConnector(producer: Celery, require_request_id: bool = False, clean_kwargs: Callable[[dict], dict] | None = None)`

Реализация транспорта для публикации задач в Celery.
- **`producer`** — экземпляр Celery.
- **`require_request_id`** — если `True`, коннектор выбрасывает `ValueError`, когда `request_id` не передан явно.
- **`clean_kwargs`** — опциональная функция для модификации `kwargs` перед отправкой в Celery. Принимает словарь и возвращает словарь. Если не передана, аргументы уходят в Celery без изменений.

**Метод `publish(queue, task_name, args=None, kwargs=None, countdown=None) -> PublishResult`**
- `queue` — имя очереди Celery.
- `task_name` — имя задачи.
- `args` — позиционные аргументы.
- `kwargs` — именованные аргументы.
- `countdown` — задержка перед выполнением (секунды).
- `request_id` — бизнес-идентификатор (если передан, используется как `task_id` Celery).

Возвращает `PublishResult(task_id, request_id).`

**Метод `revoke(task_id: str) -> None`**
- Отменяет выполнение задачи по её `task_id` (если задача ещё в очереди или выполняется). 
- Если задача уже завершена, вызов игнорируется (Celery не может отменить завершённую задачу).
- `task_id` — идентификатор задачи (тот, что вернул `publish()` в `PublishResult.task_id`).

```python
result = await publisher.generate_pdf(request_id="abc-123", payload={...})
await connector.revoke(result.task_id)  # Отменяем задачу
```

**Метод `get_task_status(task_id: str) -> dict`**

Возвращает **технический статус** задачи из Celery Result Backend (Redis db=1). Используется для мониторинга и отладки.

**Возможные статусы (`state`):**
- `PENDING` — задача ждет выполнения (или такого `task_id` не существует).
- `STARTED` — задача начала выполняться.
- `RETRY` — задача будет перезапущена.
- `FAILURE` — задача упала с ошибкой.
- `SUCCESS` — задача выполнена успешно.

**Возвращает словарь:**
```python
{
    "task_id": "b70e4ac0-3b2e-4469-bf85-f4502c10ea91",
    "state": "SUCCESS",
    "ready": True,
    "successful": True,
    "result": {"status": "completed", "request_id": "req-1"},
}
```
Пример использования (синхронный код):
```python
from task_publisher import CeleryConnector

connector = CeleryConnector(producer=celery_app)
status = connector.get_task_status("b70e4ac0-3b2e-4469-bf85-f4502c10ea91")
print(status["state"])  # "SUCCESS"
```
Пример использования (FastAPI, async-ручка):
```python
import asyncio
from fastapi import APIRouter


@router.get("/tasks/{task_id}")
async def get_task_status(task_id: str):
    status = await asyncio.to_thread(celery_connector.get_task_status, task_id)
    return status
```

### `BaseTaskPublisher(connector: BaseConnector)`
Базовый фасад, наследоваться нужно от него и добавлять свои методы.

**Защищённый метод `_publish(queue, task_name, args=None, kwargs=None, countdown=None, request_id=None)` проксирует вызов в `connector.publish`.**

**Защищённый метод `_revoke(task_id: str)` проксирует вызов в `connector.revoke`.**

### Базовые классы для тасок (`SyncDatabaseTask` / `AsyncDatabaseTask`)
Библиотека предоставляет базовые классы для Celery-тасок, чтобы у всех сервисов были одинаковые настройки ретраев и логирование (`on_retry`, `on_failure`, `on_success`).

### Использование SyncDatabaseTask (для синхронных сервисов)
```python
from task_publisher.base_tasks import SyncDatabaseTask
from app.db.database import SessionLocal


class GeneratePdfTask(SyncDatabaseTask):
    name = "generate_tour_pdf"
    session_factory = SessionLocal  # Передаем свою фабрику сессий
    soft_time_limit = 25
    time_limit = 30

    def run_sync(self, db, request_data: dict):
        # бизнес-логика
        pass
```

### Использование AsyncDatabaseTask (для асинхронных сервисов)
```python
from task_publisher.base_tasks import AsyncDatabaseTask
from app.db import AsyncSessionLocalCelery


class SoftDeleteProfileTask(AsyncDatabaseTask):
    name = "profile.soft_delete_profile"
    session_factory = AsyncSessionLocalCelery  # Передаем свою фабрику сессий

    async def run_async(self, db, user_id: int):
        # бизнес-логика
        pass
```

## Особенности
- `request_id` автоматически передаётся в `task_id` Celery (если указан).
-  если `require_request_id=True`, задачи без `request_id` не уйдут в очередь.
- `require_request_id=False` позволяет использовать коннектор без бизнес-привязки к `request_id`.
- библиотека не привязана к Celery. Коннектор реализует `Protocol` (`BaseConnector`), что означает, что можно написать любую другую реализацию, и бизнес-код не изменится.

## Гибкость с `clean_kwargs`

Если конкретному сервису нужно модифицировать аргументы перед отправкой (например, добавить `task_id` внутрь `request_data` для каких-то специфичных нужд воркера), он может передать функцию при инициализации коннектора:

```python
def my_clean_kwargs(kwargs: dict) -> dict:
    # Пример: добавляем что-то в request_data
    if "request_data" in kwargs:
        kwargs["request_data"]["custom_field"] = "value"
    return kwargs


celery_connector = CeleryConnector(
    producer=celery_app,
    require_request_id=True,
    clean_kwargs=my_clean_kwargs,  # Передаем функцию
)
```
## Мониторинг задач
Библиотека предоставляет удобные функции для получения информации о том, что сейчас происходит в Celery. Они возвращают словари с тремя ключами:
- **active** — задачи, выполняющиеся прямо сейчас.
- **reserved** — задачи, которые воркер уже забрал, но еще не начал выполнять.
- **scheduled** — отложенные задачи (с countdown или eta).

### Синхронная версия (для скриптов, CLI и Celery-тасок)
````python
import json

from task_publisher import get_task_status_sync
from app.broker.worker import celery_app


def check_queue():
    status = get_task_status_sync(celery_app, timeout=1.0)

    print(f"Active: {status['active']}")
    print(f"Reserved: {status['reserved']}")


if __name__ == "__main__":
    check_queue()
````

### Асинхронная версия (для FastAPI)
```python
from fastapi import APIRouter
from task_publisher import get_celery_task_status_async
from app.broker.worker import celery_app

router = APIRouter()


@router.get("/system/tasks")
async def get_tasks_status():
    """Показывает активные, зарезервированные и отложенные задачи Celery."""
    return await get_celery_task_status_async(celery_app)
```