# REST API v1

Base URL: `http://localhost:8080`. Авторизации пока нет. HTTP-обработчик сохраняет
событие как `pending`, после чего воркеры доставляют его независимо от клиента.

## Создать событие

```http
POST /api/v1/webhooks
Content-Type: application/json
Idempotency-Key: order-123-created

{"url":"http://receiver:8081/events","payload":{"event":"order.created","order_id":123}}
```

Новый запрос получает `202 Accepted`, `Location: /api/v1/webhooks/{id}` и тело:

```json
{"id":"550e8400-e29b-41d4-a716-446655440000","status":"pending","attempts":0}
```

Ровно один `Idempotency-Key` обязателен: от 1 до 256 видимых ASCII-символов без
пробелов. Ключ регистрозависим. Повтор с тем же URL и эквивалентным JSON возвращает
`200 OK`, тот же ID, текущее состояние и `Idempotency-Replayed: true`. Изменение
данных при том же ключе даёт `409 Conflict` и не меняет событие. Эквивалентность
определяется PostgreSQL JSONB, без потери точности больших чисел.

Тело — один JSON-объект с полями `url` и `payload`. Неизвестные поля и второе
JSON-значение запрещены. Payload может быть объектом, массивом, скаляром или JSON
`null`, но поле должно присутствовать. Допускаются значения, поддерживаемые JSONB;
PostgreSQL не поддерживает Unicode NUL и числа вне диапазона numeric.
Лимит всего тела, включая обёртку, — 1 МиБ. Лимит попыток фиксирован service: 5.

## Разрешённые адреса

`WEBHOOK_ALLOWED_URLS` — непустой список полных URL через запятую. По умолчанию
разрешён только `http://receiver:8081/events`. Пробелы вокруг элементов конфигурации
удаляются, но URL из запроса должен совпасть с элементом списка точно. Другой path,
query или порт не допускаются автоматически. Разрешены HTTP(S), без учётных данных
и fragment; длина URL не более 2048 байт.

Для локального receiver на хосте при запуске Go вне Docker:

```powershell
$env:WEBHOOK_ALLOWED_URLS = 'http://localhost:8081/events'
$env:WEBHOOK_ALLOWED_CIDRS = '127.0.0.1/32,::1/128'
```

В контейнере `localhost` означает сам контейнер. Разрешённый endpoint задаётся
оператором; при создании события DNS не запрашивается и HTTP-запрос не выполняется.
Отправитель повторно проверяет URL, разрешает только IP из `WEBHOOK_ALLOWED_CIDRS`
и соединяется с проверенным IP без повторного DNS lookup. Смешанный DNS-ответ
с запрещённым IP отклоняется целиком. Редиректы не выполняются, прокси из окружения
не используются. Подробности и настройки тестового receiver — в `docs/delivery.md`.

## Прочитать событие и список

`GET /api/v1/webhooks/{id}` принимает UUID с дефисами. Ответ `200` включает `id`,
`url`, `payload`, `status`, `attempts`, `max_attempts`, `next_retry_at`, `created_at`,
`updated_at` и `delivered_at`, если событие доставлено. Токен, срок захвата,
ключ идемпотентности и необработанный текст ошибки не выдаются.

`GET /api/v1/webhooks?limit=20&offset=0` возвращает:

```json
{"items":[],"limit":20,"offset":0,"has_more":false}
```

Предел `limit` — 1..100, `offset` — 0..2147483647. Другие query-параметры, повтор
параметра и нецелые значения дают `400`. В элементах списка нет payload и
`next_retry_at`. Порядок: от новых к старым, затем по ID при равном времени.
`has_more` определяется чтением дополнительной строки; общего count нет.
Список не является снимком на момент первой страницы.

## Ошибки и ограничения времени

```json
{"error":{"code":"idempotency_conflict","message":"Idempotency-Key was used with different data"}}
```

| HTTP | code | Причина |
| --- | --- | --- |
| 400 | `invalid_json` | Неверное JSON-тело или неизвестные поля |
| 400 | `invalid_request` | Неверные ключ, URL, payload, UUID или пагинация |
| 404 | `not_found` | Событие или маршрут отсутствует |
| 405 | `method_not_allowed` | Метод не поддерживается |
| 408 | `request_canceled` | Контекст запроса отменён |
| 409 | `idempotency_conflict` | Ключ уже использован для других данных |
| 413 | `body_too_large` | Тело превышает 1 МиБ |
| 415 | `unsupported_media_type` | Не указан `application/json` |
| 500 | `internal_error` | Неожиданная ошибка, включая недоступность БД |
| 504 | `request_timeout` | Операция не завершилась до deadline |

Ошибки не отражают присланный URL, payload или сырую ошибку БД. API добавляет
`X-Request-ID` и `Cache-Control: no-store` к JSON-ответам. Отмена со стороны клиента
не гарантирует получение им ответа. Таймаут операций API — 5 секунд; время чтения
тела дополнительно ограничено HTTP ReadTimeout. Таймаут POST может произойти после
фиксации вставки — повторяй запрос с тем же ключом.

## Метрики и проверки

`GET /metrics` отдаёт `webhook_http_requests_total`,
`webhook_http_request_duration_seconds` и показатели Go runtime. HTTP-метрики
используют шаблоны маршрутов и ограниченный набор методов, а не URL с ID или query.
Это реальные измерения запросов текущего процесса, без заявленных SLA.
`/health` и `/ready` сохраняют поведение; readiness не проверяет версию схемы.

Unit-тесты проверяют валидацию, идемпотентный сценарий service, пагинацию, HTTP-коды,
лимит тела, сокрытие полей и метки метрик. Интеграционные тесты дополнительно
проверяют JSONB-равенство, выборку страниц и путь HTTP → service → PostgreSQL:

```powershell
$env:TEST_DATABASE_URL = 'postgres://webhook:webhook_dev@localhost:5432/webhook?sslmode=disable'
go test -count=1 -v ./internal/repository/postgres
```

Без доступной БД интеграционные сценарии пропускаются. OpenAPI-контракт находится
в `docs/openapi.yaml`.
# История и ручной повтор

Дополнительно доступны `GET /api/v1/webhooks/{id}/attempts` с limit/offset и
`POST /api/v1/webhooks/{id}/retry` с пустым телом и обязательным Idempotency-Key.
Повтор разрешён для failed и добавляет пять попыток, сохраняя общий счётчик.
Ответы повтора: 202 для нового запроса, 200 для replay, 409 для неподходящего состояния.
Полный контракт и примеры — в [operations.md](operations.md) и [openapi.yaml](openapi.yaml).
