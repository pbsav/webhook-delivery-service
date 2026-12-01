# Локальная разработка на Windows

Go 1.27.4 или новее. Та же версия закреплена в Dockerfile и `go.mod`.
При стандартном `GOTOOLCHAIN=auto` команда `go` загрузит нужную версию автоматически,
даже если системный Go старее. Для первой загрузки нужен доступ в интернет.

```powershell
docker compose up -d postgres
docker compose run --rm migrate up
$env:DATABASE_URL = 'postgres://webhook:webhook_dev@localhost:5432/webhook?sslmode=disable'
$env:WEBHOOK_ALLOWED_URLS = 'http://localhost:8081/events'
$env:WEBHOOK_ALLOWED_CIDRS = '127.0.0.1/32,::1/128'
go run ./cmd/app
```

Приложение читает переменные окружения, **не загружает `.env` автоматически**.
Файл `.env` читает Docker Compose. Для локального запуска задавай переменные
в PowerShell; если меняешь порт или учётные данные БД, обнови `DATABASE_URL`.
Остановка: Ctrl+C. В контейнере обрабатывается также SIGTERM.
Receiver для этого режима запускается во втором терминале: `go run ./cmd/receiver`.
По умолчанию он слушает `:8081`; для локального режима можно задать
`RECEIVER_ADDR=127.0.0.1:8081`.

## Конфигурация

| Переменная | По умолчанию | Назначение |
| --- | --- | --- |
| `DATABASE_URL` | обязательна | Строка подключения PostgreSQL |
| `HTTP_ADDR` | `:8080` | Адрес HTTP-сервера |
| `DB_MAX_CONNS` | `10` | Максимум соединений пула |
| `STARTUP_TIMEOUT` | `10s` | Таймаут подключения при запуске |
| `DB_PING_TIMEOUT` | `2s` | Таймаут проверки `/ready`, максимум `10s` |
| `SHUTDOWN_TIMEOUT` | `10s` | Время завершения активных HTTP-запросов |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `WEBHOOK_ALLOWED_URLS` | `http://receiver:8081/events` | Разрешённые полные URL получателей через запятую |
| `WEBHOOK_ALLOWED_CIDRS` | `172.30.20.0/24` | Разрешённые IP-сети доставки, включая результаты DNS |
| `WORKER_COUNT` | `4` | Число воркеров, 1..8 |
| `DELIVERY_TIMEOUT` | `3s` | Таймаут отправки |
| `WORKER_DB_TIMEOUT` | `2s` | Таймаут операции repository в воркере |
| `CLAIM_LEASE` | `15s` | Срок захвата задачи |
| `WORKER_POLL_INTERVAL` | `250ms` | Ожидание пустой очереди или ошибки захвата |
| `RECOVERY_INTERVAL` | `5s` | Интервал восстановления истёкших захватов |
| `RETRY_BASE_DELAY` | `1s` | База экспоненциальной задержки |
| `RETRY_MAX_DELAY` | `1m` | Верхняя граница задержки |
| `METRICS_POLL_INTERVAL` | `5s` | Интервал снимков очереди для мониторинга |
| `METRICS_DB_TIMEOUT` | `2s` | Таймаут SQL-снимка очереди |

`POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`, `POSTGRES_PORT` и `HTTP_PORT`
настраивают окружение Compose. В контейнере приложения адрес БД — `postgres`,
а HTTP-сервер всегда слушает `:8080`; `HTTP_PORT` меняет опубликованный порт хоста.
При увеличении `SHUTDOWN_TIMEOUT` увеличь `stop_grace_period` в Compose с запасом.
`CLAIM_LEASE` и `SHUTDOWN_TIMEOUT` должны вмещать `DELIVERY_TIMEOUT`,
`WORKER_DB_TIMEOUT` и запас 1 секунду. При изменении `DELIVERY_NETWORK_SUBNET`
обнови `WEBHOOK_ALLOWED_CIDRS`. Если подсеть занята другой сетью Docker, выбери
другую свободную подсеть для обеих настроек.


Для подписанной доставки задай WEBHOOK_SIGNING_SECRET (32–4096 байт) в обоих терминалах: приложения и receiver. Без этой переменной запуск на хосте остаётся без подписи. Подробнее — [operations.md](operations.md).
