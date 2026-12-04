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
            kwargs={"request_data": {"payload": payload}},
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
print(result.task_id)  # abc-123
print(result.request_id)  # abc-123
```
если не передавать `request_id`, Celery сам сгенерирует `task_id`

## API
### `CeleryConnector(producer: Celery, require_request_id: bool = False)`

Реализация транспорта для публикации задач в Celery.
- **`producer`** — экземпляр Celery.
- **`require_request_id`** — если `True`, коннектор выбрасывает `ValueError`, когда в `args/kwargs` нет `request_id`.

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

### `BaseTaskPublisher(connector: BaseConnector)`
Базовый фасад, наследоваться нужно от него и добавлять свои методы.

**Защищённый метод `_publish(queue, task_name, args=None, kwargs=None, countdown=None, request_id=None)` проксирует вызов в `connector.publish`.**

**Защищённый метод `_revoke(task_id: str)` проксирует вызов в `connector.revoke`.**

## Особенности
- `request_id` автоматически передаётся в `task_id` Celery (если указан).
-  если `require_request_id=True`, задачи без `request_id` не уйдут в очередь.
- `require_request_id=False` позволяет использовать коннектор без бизнес-привязки к `request_id`.
- библиотека не привязана к Celery. Коннектор реализует `Protocol` (`BaseConnector`), что означает, что можно написать любую другую реализацию, и бизнес-код не изменится.

## Базовые классы для тасок (`SyncDatabaseTask` / `AsyncDatabaseTask`)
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