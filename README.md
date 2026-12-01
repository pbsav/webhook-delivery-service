# Reliable Webhook Delivery Service

[![CI](https://github.com/pbsav/webhook-delivery-service/actions/workflows/ci.yml/badge.svg)](https://github.com/pbsav/webhook-delivery-service/actions/workflows/ci.yml)

Сервис доставки webhook на Go с очередью в PostgreSQL. API принимает событие,
а воркеры отправляют его получателю, повторяют временные ошибки и восстанавливают
задания после падения процесса. Отдельный брокер сообщений не требуется.

**Стек:** Go 1.27.4, PostgreSQL 17, pgxpool, chi, Docker Compose, Prometheus, Grafana, k6.

## Что реализовано

- Идемпотентное создание событий: одинаковый ключ и эквивалентный JSON возвращают прежнее событие; другой payload даёт 409.
- Конкурентный захват через `FOR UPDATE SKIP LOCKED`, ограниченный пул воркеров.
- Повторы для 429, 5xx и сетевых ошибок с exponential backoff и jitter.
- Восстановление истёкших захватов; claim token защищает результат от записи старым воркером.
- HMAC-SHA256: подпись тела, ID, номера попытки и timestamp; проверка в тестовом receiver.
- История попыток с HTTP-статусом, длительностью и безопасной причиной ошибки.
- Ручной повтор неудачного события с отдельным ключом идемпотентности.
- Точный allowlist URL и проверка IP из DNS; запрет редиректов и прокси из окружения.
- Корректная остановка с завершением начатых доставок.
- Метрики, Grafana dashboard, alert rules, интеграционные и аварийные тесты, CI.

## Как устроена доставка

```mermaid
flowchart LR
    Client[Клиент] -->|POST /webhooks| API[HTTP API]
    API -->|Сохранить событие| DB[(PostgreSQL)]
    DB -->|Захват с lease и token| Worker[Пул воркеров]
    Worker -->|Подписанный HTTP POST| Receiver[Получатель]
    Worker -->|Результат или время повтора| DB
    Recovery[Recovery] -->|Восстановить истёкшие захваты| DB
    Metrics[Prometheus / Grafana] -->|Метрики API и очереди| API
```

HTTP-запрос выполняется без удержания транзакции БД. Захват и открытие записи
истории атомарны; результат и завершение истории тоже сохраняются вместе.

Доставка допускает дубли: получатель может принять запрос, а отправитель —
потерять ответ или упасть до сохранения результата. Получатель должен выполнять
бизнес-дедупликацию по стабильному `X-Webhook-ID`. После исчерпания попыток событие
переходит в `failed`; ручной повтор добавляет пять попыток, сохраняя ID и историю.

## Быстрый запуск

Нужны Docker Engine с Linux-контейнерами и Docker Compose.

```sh
cp .env.example .env
docker compose up --build -d
curl http://localhost:8080/health
curl http://localhost:8080/ready
```

В PowerShell вместо `cp` можно использовать `Copy-Item`. API, БД и receiver
публикуются только на loopback: порты 8080, 5432 и 8081. Миграции применяются
до запуска приложения. Подпись в Compose включена; секрет из примера — локальный.

Отправить событие из Bash:

```sh
curl -i http://localhost:8080/api/v1/webhooks \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-123-created' \
  -d '{"url":"http://receiver:8081/events","payload":{"event":"order.created","order_id":123}}'
```

API вернёт 202 с ID. Состояние доступно через `GET /api/v1/webhooks/{id}`.
Логи: `docker compose logs -f app receiver`. Остановка: `docker compose down`
(данные сохраняются в именованных томах).

Запуск без контейнера приложения и параметры окружения: [локальная разработка](docs/local-development.md).

## API

| Метод | Путь | Назначение |
| --- | --- | --- |
| POST | `/api/v1/webhooks` | Создать событие; нужен `Idempotency-Key` |
| GET | `/api/v1/webhooks` | Список событий с limit/offset |
| GET | `/api/v1/webhooks/{id}` | Текущее состояние и payload |
| GET | `/api/v1/webhooks/{id}/attempts` | История попыток с limit/offset |
| POST | `/api/v1/webhooks/{id}/retry` | Повторить `failed`; пустое тело и `Idempotency-Key` |
| GET | `/health`, `/ready`, `/metrics` | Состояние процесса, доступность БД и метрики |

Контракт: [описание API](docs/api.md), [OpenAPI](docs/openapi.yaml),
[подпись, история и ручной повтор](docs/operations.md).

## Проверки

```sh
go test ./...
go vet ./...
go mod tidy -diff
```

Без `TEST_DATABASE_URL` интеграционные тесты БД пропускаются. С отдельной тестовой
PostgreSQL доступны проверки миграций up/down/up, гонок создания и захвата,
истории, отката транзакций и 16 конкурентных ручных повторов:

```sh
TEST_DATABASE_URL='postgres://user:password@localhost:5432/webhook_test?sslmode=disable' \
  go test -race -count=1 -timeout=3m ./...
```

На Windows для `-race` нужен C-компилятор. Аварийные тесты создают отдельный
Compose-проект и очищают собственные данные:

```sh
go test -count=1 -timeout=12m -v ./tests/e2e -args -compose
```

Восемь сценариев: исчерпание попыток на 503/429, немедленный отказ на 400,
таймауты, недоступность получателя, SIGKILL с восстановлением и старым токеном,
SIGTERM во время доставки, ручной повтор с подписью и проверкой истории.
GitHub Actions выполняет проверки Go, PostgreSQL/`-race`, govulncheck, сборку,
валидацию мониторинга и k6, затем Compose E2E. [Подробности проверок](docs/testing.md).

## Наблюдаемость и нагрузка

```sh
docker compose --profile monitoring up --build -d
```

Prometheus: `http://localhost:9090`, Grafana: `http://localhost:3000`.
Datasource и dashboard загружаются автоматически; локальные данные входа —
в `.env.example`. Очередь опрашивается по таймеру, scrape читает кэш.

Три сценария k6 проверяют смешанную API-нагрузку, гонку идемпотентности и сквозную
доставку. Сохраняются исходные JSON и сверка результатов.
Есть [отчёт локального прогона](docs/benchmarks/2026-12-01/README.md): он относится
к схеме 1, до добавления HMAC и истории попыток. Это не измерение текущей версии
и не оценка максимальной мощности или SLA.

## Границы текущей версии

- API пока без авторизации и рассчитан на локальное окружение.
- Один секрет подписи на доверенную группу получателей; ротация ключей не реализована.
- Нет лимита размера очереди, автоматической очистки истории и обработки `Retry-After`.
- `/ready` проверяет соединение с БД, а не версию схемы. Текущая версия схемы — 3.
- Подпись с окном времени не заменяет дедупликацию у получателя.

## Документация

- [Локальная разработка и конфигурация](docs/local-development.md)
- [Схема и миграции](docs/database.md), [операции очереди](docs/repository.md)
- [Доставка, повторы и восстановление](docs/delivery.md)
- [Подпись, история и ручной повтор](docs/operations.md)
- [Мониторинг](docs/monitoring.md), [нагрузочные сценарии](docs/loadtesting.md)
- [Тесты и CI](docs/testing.md)
