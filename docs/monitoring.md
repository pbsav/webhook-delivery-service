# Мониторинг

```powershell
docker compose --profile monitoring up --build -d
```

Prometheus: `http://localhost:9090`; Grafana: `http://localhost:3000`.
Локальные credentials: `GRAFANA_ADMIN_USER=admin`,
`GRAFANA_ADMIN_PASSWORD=webhook_grafana_dev`. Они предназначены для разработки;
порты публикуются только на loopback. Порты меняются через `PROMETHEUS_PORT`
и `GRAFANA_PORT`. Datasource и дашборд Webhook Delivery создаются provisioning-файлами.

Обычный `docker compose up` мониторинг не поднимает. Для остановки используй
`docker compose --profile monitoring down` или `make down`. Данные сохраняются
в `prometheus_data` и `grafana_data`. Prometheus хранит данные 7 дней.
Grafana admin password применяется при инициализации её БД: изменение env
не является автоматической сменой пароля существующего пользователя.

## Дашборд

12 панелей: доступность приложения, возраст снимка, API RPS/p95 и 5xx, очередь
по статусам, due/expired, возраст старейшей готовой задачи, результаты доставки,
сквозной p95, ошибки записи/потеря токена и успешность снимка.
На пустом приложении панели rate/percentile могут не иметь данных: нужны запросы
и хотя бы несколько scrapes. Отсутствие наблюдений не подменяется нулевой задержкой.
Дашборд хранится в `monitoring/grafana/dashboards/webhook.json`; изменения делаются
в исходном файле, а не сохраняются поверх provisioning через UI.

HTTP rate и p95 ограничены `/api/v1/*`, без health/scrape. 409 при проверке
идемпотентности — ожидаемый ответ, не 5xx. Значения p95 вычисляются из histogram
buckets и являются оценкой; исходные k6 Trends в отчёте имеют другую точность.

## Метрики

| Метрика | Смысл |
| --- | --- |
| `webhook_http_requests_total` | Завершённые HTTP-запросы; method, route-шаблон, status |
| `webhook_http_request_duration_seconds` | Длительность HTTP-запросов |
| `webhook_delivery_attempts_total` | Завершённые вызовы send, включая сетевые ошибки |
| `webhook_delivery_duration_seconds` | Длительность send |
| `webhook_delivery_results_total{outcome}` | Сохранённый результат либо claim_lost/persist_error |
| `webhook_event_delivery_latency_seconds` | Возраст события при успешной записи доставки |
| `webhook_recovered_tasks_total` | Число восстановленных или завершённых по лимиту захватов |
| `webhook_queue_tasks{status}` | Число событий каждого из четырёх статусов в БД |
| `webhook_queue_due_tasks` | Pending с наступившим временем попытки |
| `webhook_queue_expired_claims` | Processing с истёкшим lease |
| `webhook_queue_oldest_due_age_seconds` | Время с наступления срока старейшей due-задачи |
| `webhook_queue_snapshot_success` | Успех последней попытки сбора (0/1) |
| `webhook_queue_snapshot_timestamp_seconds` | Unix-время последнего успешного снимка |
| `webhook_queue_snapshot_duration_seconds` | Длительность последнего SQL-сбора |

Сквозной histogram включает очередь и backoff, а не только HTTP send. Он
использует timestamp создания в БД и часы приложения в момент подтверждённой
записи результата; часы должны быть согласованы. Нагрузочный сценарий доставки
отдельно вычисляет `delivered_at-created_at` по двум timestamp PostgreSQL.

## Снимок очереди

Один aggregate SQL-запрос выполняется сразу при старте и затем по
`METRICS_POLL_INTERVAL=5s`, с `METRICS_DB_TIMEOUT=2s`. Результат публикуется как
неизменяемый атомарный кэш. `/metrics` SQL не выполняет. При ошибке сохраняются
последние числа и timestamp, но success становится 0. Поэтому отсутствие доступа
к БД не выглядит как свежая пустая очередь. Дашборд скрывает queue counts при
ошибке или возрасте снимка больше 30 секунд и отдельно показывает проблему источника.

Запрос агрегирует всю таблицу, включая terminal states; цена растёт с историей.
В текущей небольшой БД это измеренный базовый вариант. Для большой истории нужно
измерить стоимость и выбрать retention/агрегаты вместо учащения full scan.
Минимальный интервал конфигурации — 10ms, но default 5s не следует уменьшать без причины.

Queue gauges отражают глобальную БД: не суммируй их по репликам. Дашборд использует
max, а process counters/histograms суммирует. В текущем Compose один app; для
нескольких реплик потребуются отдельные scrape targets с корректными instance labels.
При остановке monitor получает отмену запроса и завершается до закрытия пула БД.

## Правила оповещения

- `WebhookAppDown`: scrape приложения недоступен 1 минуту.
- `WebhookQueueSnapshotUnavailable`: приложение доступно, но снимок отсутствует,
  неуспешен или старее 30s в течение минуты.
- `WebhookQueueLag`: свежий снимок показывает due age >30s в течение минуты.
- `WebhookPersistenceErrors`: появилась ошибка записи результата за последние 5 минут.

Пороги предназначены для локального примера и требуют настройки под реальные
требования. Правила видны в Prometheus; Alertmanager/внешние уведомления не настроены.
Ни email, ни сообщения в сторонние сервисы не отправляются.

```powershell
make monitoring-check
```

Тесты правил проверяют недоступность app, проблему источника и отсутствие ложной
backlog-тревоги на невалидном снимке. Проверены живой target, datasource Grafana,
импорт 12 панелей, синтаксис всех их PromQL и запрос через backend Grafana.
