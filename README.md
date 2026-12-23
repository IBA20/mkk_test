# Сервис асинхронного процессинга платежей

FastAPI, Pydantic v2, SQLAlchemy 2.0 (async), PostgreSQL, RabbitMQ (FastStream), Alembic.

## Запуск

```bash
cp .env.example .env      # задайте свой API_KEY
docker compose up --build
```

API: http://localhost:8000, RabbitMQ UI: http://localhost:15672 (guest/guest).
Миграции применяет сервис `migrate` до старта `api` и `consumer`.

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
  берёт события через `FOR UPDATE SKIP LOCKED` и помечает опубликованными только после
  publisher confirm. Гарантия — at-least-once.
- **Идемпотентность API.** Уникальный индекс и `ON CONFLICT DO NOTHING`; хеш тела
  отличает повтор от переиспользования ключа.
- **Идемпотентность consumer.** Шлюз вызывается только для `pending`, статус меняется
  условным `UPDATE`, доставленный webhook повторно не отправляется.
- **Retry.** Всего 3 попытки, паузы 2 и 4 с, через TTL-очереди: consumer не спит и не
  блокирует слот. Повторяются технические сбои (БД, webhook не 2xx). Результат оплаты
  сохраняется до отправки webhook, поэтому повтор не проводит платёж заново.
- **DLQ.** Исчерпавшие попытки (заголовок `x-error`) и некорректные сообщения.
  После устранения причины их можно перенести в `payments.new` (Shovel / Move messages).

## Принятые решения и ограничения

- «10% ошибка» шлюза трактуется как отказ в оплате: статус `failed`, без retry.
- Webhook доставляется at-least-once: получатель должен дедуплицировать по `payment_id`.
- При параллельной доставке дубля шлюз может быть вызван дважды (статус запишется один
  раз). С реальным шлюзом нужно передавать `payment_id` как его ключ идемпотентности.
- Для production не хватает: защиты от SSRF по `webhook_url`, HMAC-подписи webhook,
  очистки outbox, метрик, мониторинга DLQ, отдельного процесса relay при росте нагрузки.
- `/docs` и `/openapi.json` открыты; ключ требуется для всех эндпоинтов API.

## Разработка

Зависимости управляются через [uv](https://docs.astral.sh/uv/), версии зафиксированы в `uv.lock`.

```bash
uv sync                      # окружение с dev-зависимостями
uv run pre-commit install    # ruff check и ruff format перед каждым коммитом
uv run pytest
uv run pre-commit run --all-files
```

Добавить зависимость: `uv add <пакет>` (для разработки: `uv add --dev <пакет>`).
