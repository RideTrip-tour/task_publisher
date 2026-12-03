# task_publisher
Общая библиотека для публикации задач в Celery с поддержкой идемпотентности и опциональной валидацией `request_id`.

Используется паттерн `Protocol`, библиотека позволяет легко заменить Celery на другой брокер (Kafka, RabbitMQ) без изменения бизнес-логики.

## Установка
```bash
# в requirements.txt

task_publisher @ git+ssh:://github.com/RideTrip-tour/task_publisher.git@<commit_hash>
```

## Быстрый старт
### 1. Создайте коннектор
```python
from celery import Celery
from task_publisher import CeleryConnector, BaseTaskPublisher

celery_app = Celery("my_service", broker="redis://localhost:6379/0")

# require_request_id=True — коннектор будет падать, если в задаче нет request_id
connector = CeleryConnector(producer=celery_app, require_request_id=True)
```
### 2. Создайте свой фасад
```python
class MyTaskPublisher(BaseTaskPublisher):
    async def generate_pdf(self, request_id: str, payload: dict):
        return await self._publish(
            queue="pdf",
            task_name="generate_pdf",
            kwargs={"request_id": request_id, "payload": payload},
        )


publisher = MyTaskPublisher(connector=connector)
```
### 3. Отправьте задачу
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
Базовый фасад. Наследуйтесь от него и добавляйте свои методы.

**Защищённый метод `_publish(queue, task_name, args=None, kwargs=None, countdown=None)` проксирует вызов в `connector.publish`.**

**Защищённый метод `_revoke(task_id: str)` проксирует вызов в `connector.revoke`.**

## Особенности
- `request_id` автоматически передаётся в `task_id` Celery (если указан).
-  если `require_request_id=True`, задачи без `request_id` не уйдут в очередь.
- `require_request_id=False` позволяет использовать коннектор без бизнес-привязки к `request_id`.

## Расширяемость
Библиотека не привязана к Celery. Коннектор реализует `Protocol` (`BaseConnector`), что означает, что можzj написать любую другую реализацию, и бизнес-код не изменится.

Например, если завтра вы решите перейти с Celery на Kafka, вам нужно будет написать только один новый класс:

```python
# kafka_connector.py
from task_publisher import PublishResult


class KafkaConnector:
    def __init__(self, producer):
        self._producer = producer

    async def publish(
        self,
        queue: str,
        task_name: str,
        args: list | None = None,
        kwargs: dict | None = None,
        countdown: int | None = None,
    ) -> PublishResult:
        # логика отправки в Kafka
        # ...
        return PublishResult(task_id="...", request_id="...")
```
И затем просто подставить его в фасад:
```python
connector = KafkaConnector(producer=kafka_producer)
publisher = MyTaskPublisher(connector=connector)
```
Благодаря `typing.Protocol`, Python не потребует наследоваться от `BaseConnector`. Достаточно, чтобы у класса был метод `publish` с нужной сигнатурой.
