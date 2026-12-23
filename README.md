# Сервис асинхронного процессинга платежей

FastAPI, Pydantic v2, SQLAlchemy 2.0 (async), PostgreSQL, RabbitMQ (FastStream), Alembic.

## Запуск

```bash
cp .env.example .env      # задайте свой API_KEY
docker compose up -d --build
```

API: http://localhost:8000, RabbitMQ UI: http://localhost:15672 (guest/guest).
Миграции применяет сервис `migrate` до старта `api` и `consumer`.

## Локальная разработка

PostgreSQL и RabbitMQ работают в контейнерах, приложение — на хосте.
Перед запуском остановите основной compose (`docker compose down`): порты пересекаются.

```bash
cp .env.example .env
cp .env.local.example .env.local
uv sync
docker compose -f docker-compose.local.yml up -d --wait
uv run alembic upgrade head
```

Каждый процесс запускается в своём терминале:

```bash
uv run uvicorn app.main:app --reload
uv run faststream run app.consumer:app
uv run python scripts/webhook_receiver.py   # демо-приёмник вебхуков
```

В этом режиме в `webhook_url` указывайте `http://localhost:9000/ok` вместо `http://webhook:9000/ok`.

Остановить инфраструктуру: `docker compose -f docker-compose.local.yml down`
(с `-v` удалятся и данные).

## Примеры

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H 'X-API-Key: change-me-secret' \
  -H 'Idempotency-Key: order-1001' \
  -H 'Content-Type: application/json' \
  -d '{"amount":"100.50","currency":"RUB","description":"Заказ 1001",
       "metadata":{"order_id":1001},"webhook_url":"http://webhook:9000/ok"}'
# 202 {"payment_id":"...","status":"pending","created_at":"..."}

curl -H 'X-API-Key: change-me-secret' http://localhost:8000/api/v1/payments/<payment_id>

docker compose logs -f webhook consumer
```

Чтобы увидеть retry и DLQ, укажите `"webhook_url":"http://webhook:9000/fail"` (и новый ключ).

| Код | Когда |
|-----|-------|
| 202 | платёж принят (в том числе повтор с тем же ключом и телом) |
| 401 | нет или неверный `X-API-Key` |
| 404 | платёж не найден |
| 409 | `Idempotency-Key` использован с другим телом |
| 422 | невалидный запрос или нет `Idempotency-Key` |

## Архитектура

```
POST -> [TX: payments + outbox] -> relay -> payments -> payments.new -> consumer -> gateway, БД, webhook
                                               ^                          |
                                               +-- payments.retry.* (TTL) +-> payments.dlx -> payments.dlq
```

- **Outbox.** Платёж и событие пишутся в одной транзакции. Relay (фоновая задача в API)
  берёт события в аренду короткой транзакцией и публикует их уже вне её. Гарантия —
  at-least-once. Ошибки самого сообщения ограничены 3 попытками (`failed_at`, `last_error`);
  при недоступном брокере попытки не расходуются. Вернуть событие в работу:
  `UPDATE outbox SET failed_at = NULL, attempts = 0 WHERE id = ...`.
- **Идемпотентность API.** Уникальный индекс и `ON CONFLICT DO NOTHING`; хеш тела
  отличает повтор от переиспользования ключа.
- **Идемпотентность consumer.** Шлюз вызывается только при первом захвате платежа, статус меняется
  условным `UPDATE`, доставленный webhook повторно не отправляется.
- **Retry.** Всего 3 попытки, паузы 2 и 4 с, через TTL-очереди: consumer не спит и не
  блокирует слот. Повторяются технические сбои (БД, webhook не 2xx). Результат оплаты
  сохраняется до отправки webhook, поэтому повтор не проводит платёж заново.
- **Падения consumer.** `payments.new` — quorum-очередь с `x-delivery-limit=5`.
  При обновлении со старой версии удалите эту очередь: тип существующей изменить нельзя.
- **DLQ.** Исчерпавшие попытки (заголовок `x-error`) и некорректные сообщения.
  После устранения причины их можно перенести в `payments.new` (Shovel / Move messages).

## Принятые решения и ограничения

- «10% ошибка» шлюза трактуется как отказ в оплате: статус `failed`, без retry.
- Webhook доставляется at-least-once: получатель должен дедуплицировать по `payment_id`.
- **Шлюз вызывается не более одного раза на платёж.** `gateway_started_at` фиксируется до
  вызова. Если после этого результата нет (падение, таймаут, сбой БД), платёж остаётся
  `pending`, сообщение уходит в DLQ и требует ручной сверки со шлюзом:
  - списание прошло или отклонено: выставить `status` и `processed_at`, вернуть сообщение
    из DLQ (отправится только webhook);
  - шлюз точно не получал запрос: обнулить `gateway_started_at`, вернуть сообщение.
- Для production не хватает: защиты от SSRF по `webhook_url`, HMAC-подписи webhook,
  очистки outbox, метрик, мониторинга DLQ, отдельного процесса relay при росте нагрузки.
- `/health`, `/health/ready`, `/docs` открыты; эндпоинты платежей требуют `X-API-Key`.

## Следующий шаг: отдельная доставка webhook

Сейчас по ТЗ один consumer делает всё, а на webhook есть 3 попытки с паузами 2 и 4 с.
Если получатель недоступен дольше, платёж сохраняет свой статус, `webhook_delivered_at`
остаётся пустым, а сообщение уходит в DLQ. Результат можно получить через GET.

Для production обработку и уведомление стоит разделить:

- consumer платежей сохраняет статус и в той же транзакции пишет в outbox событие
  «отправить webhook»;
- отдельный consumer доставляет webhook из своей очереди с длинными паузами
  (например, 10 с, 1 мин, 10 мин, 1 ч) и имеет свою DLQ.

Тогда медленный получатель не тормозит платежи, а недоставленные уведомления не
смешиваются с платежами, которые требуют сверки со шлюзом.

## Следующий шаг: relay отдельным сервисом

Сейчас relay работает фоновой задачей в каждом процессе API: лишний сервис не нужен, а
`SKIP LOCKED` не даёт экземплярам брать одни и те же события одновременно. Минусы: каждый
экземпляр опрашивает базу, relay делит с API пул соединений и event loop, его нельзя
отдельно масштабировать и мониторить.

При росте нагрузки relay стоит запускать отдельным процессом из того же образа:

```yaml
  relay:
    <<: *app
    command: python -m app.outbox
    restart: unless-stopped
    depends_on:
      migrate: {condition: service_completed_successfully}
      rabbitmq: {condition: service_healthy}
```

Для этого в `app/outbox.py` нужна точка входа (настройка логирования и
`asyncio.run(run_relay())`), а из `lifespan` API — убрать запуск relay.

## Разработка

Зависимости управляются через [uv](https://docs.astral.sh/uv/), версии зафиксированы в `uv.lock`.

```bash
uv sync                      # окружение с dev-зависимостями
uv run pre-commit install    # ruff check и ruff format перед каждым коммитом
uv run pytest
uv run pre-commit run --all-files
```

Добавить зависимость: `uv add <пакет>` (для разработки: `uv add --dev <пакет>`).
