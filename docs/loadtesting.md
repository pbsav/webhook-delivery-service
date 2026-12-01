# Нагрузочные сценарии k6

Скрипты находятся в `loadtest`; закреплена версия `grafana/k6:2.4.0`.
Они создают события и доставляют их receiver. Используй отдельный тестовый проект
с собственной БД, сетью и портами, а не рабочие данные. При первой сборке нужны
доступ к Docker Hub и Go-модулям. Первая загрузка Grafana также требует места и времени.

## Воспроизводимый запуск

Пример PowerShell для отдельного проекта (выбранная подсеть должна быть свободна):

```powershell
$env:POSTGRES_PORT='0'
$env:HTTP_PORT='0'
$env:RECEIVER_PORT='0'
$env:PROMETHEUS_PORT='0'
$env:GRAFANA_PORT='0'
$env:DELIVERY_NETWORK_SUBNET='172.30.210.0/24'
$env:WEBHOOK_ALLOWED_CIDRS='172.30.210.0/24'
docker compose --project-name webhook-measure --profile monitoring up --build -d

$env:LOADTEST_RUN_ID='api-low-' + [guid]::NewGuid().ToString('N')
$env:LOADTEST_SECONDS='30'
$env:LOADTEST_CREATE_RPS='10'
$env:LOADTEST_READ_RPS='40'
docker compose --project-name webhook-measure --profile loadtest run --rm --no-deps k6 run /scripts/api.js

$env:LOADTEST_RUN_ID='race-' + [guid]::NewGuid().ToString('N')
docker compose --project-name webhook-measure --profile loadtest run --rm --no-deps k6 run /scripts/idempotency.js

$env:LOADTEST_RUN_ID='delivery-' + [guid]::NewGuid().ToString('N')
$env:LOADTEST_SECONDS='20'
$env:LOADTEST_DELIVERY_RPS='5'
docker compose --project-name webhook-measure --profile loadtest run --rm --no-deps k6 run /scripts/delivery.js

docker compose --project-name webhook-measure port grafana 3000
# Завершение с удалением данных только этого тестового проекта:
docker compose --project-name webhook-measure --profile monitoring --profile loadtest down --volumes --remove-orphans
```

Порт `0` просит Docker выбрать свободный порт на loopback. K6 использует внутренний
адрес `http://app:8080`, поэтому ему не нужен порт хоста. Полный URL receiver и его
подсеть должны соответствовать настройкам sender. Сбои и задержки receiver для
базового измерения отключены: `RECEIVER_STATUS=204`, `RECEIVER_FAIL_FIRST=0`, `RECEIVER_DELAY=0s`.
Для воспроизведения настроек см. `.env.example` и environment.json отчёта.

При обычном локальном окружении также доступны `make load-api`, `load-idempotency`,
`load-delivery`; они используют выбранное окружение, не создавая отдельную БД сами.
При смене параметров обязательно используй новый RUN_ID либо оставь его пустым
для автоматического создания в setup. Повтор прежнего ID может дать replay вместо
новой вставки и намеренно провалить пороги. API-скрипт перед нагрузкой создаёт 50 seed-
событий для чтения; они тоже сохраняются в БД и доставляются.

## Сценарии

| Скрипт | Нагрузка | Проверки |
| --- | --- | --- |
| `api.js` | Независимые constant-arrival-rate для POST и GET по ID | Статусы, JSON, dropped iterations, отдельные create/read Trends |
| `idempotency.js` | 20 VU, 100 итераций по одному ключу; два POST на итерацию | Ровно 1 new, 99 replay и 100 conflict |
| `delivery.js` | Constant-arrival-rate новых событий с последующим GET polling | Все accepted наблюдены как delivered; DB timestamp latency |

Настройки: `LOADTEST_SECONDS`, `LOADTEST_CREATE_RPS`, `LOADTEST_READ_RPS`,
`LOADTEST_DELIVERY_RPS`, `LOADTEST_RUN_ID`. Compose передаёт длительность как
`DURATION_SECONDS`. При запуске k6 вне Docker это и есть имя env скрипта.
Ошибочные или неположительные параметры отклоняются.

В API-скрипте одна итерация создаёт один запрос; setup и служебные запросы не входят
в custom create/read Trends. Планировщик запускает итерации независимо от отклика.
Для оценки сверяй фактические counters, а не только rate×duration. Delivery-скрипт
создаёт событие и опрашивает его каждые 50ms; 5 events/s не означают всего 5 HTTP/s.
Задержка вычисляется из меток PostgreSQL с миллисекундной точностью, поэтому период
polling не добавляется к измеренному `delivered_at-created_at`.

Сценарии требуют 0 неожиданных ответов и 0 dropped iterations. Delivery также
проверяет отсутствие незавершённых итераций и наличие хотя бы одной
подтверждённой доставки: остановленная итерация не может дать ложный успех.
Каждый VU имеет gauge: 1 во время итерации и 0 после её завершения. Принудительная
остановка оставляет 1 и проваливает отдельный порог этого VU. Пороги рассчитаны на
локальный запуск одного генератора с maxVUs=50. JSON содержит delivery_accounting
со сверкой accepted/completed/unconfirmed и unfinished_iterations.
Для успешного результата все принятые события должны получить подтверждение;
увеличение gracefulStop до 20s даёт запас для POST и наблюдения, но не заменяет проверки.
Пороги p95 —
1000ms для POST, 500ms для GET и 3000ms для доставки — это бюджеты теста, не SLA.
409 в конфликтной части считается ожидаемым ответом. Неожиданный 409 при создании
новой задачи считается ошибкой. Пороги проверяются при завершении; ненулевой exit
нужно рассматривать вместе с JSON, а не выбирать только удачные latency числа.

## Результаты и интерпретация

JSON записывается в `loadtest/results/{api,idempotency,delivery}-summary.json` и
перезаписывается следующим запуском того же скрипта. Каталог игнорируется Git;
для сохранения измерений копируй файлы в отдельный каталог. `LOADTEST_RESULTS_DIR`
позволяет выбрать другой bind-каталог. Скрипты монтируются read-only; для записи
результатов процесс k6 в контейнере использует uid 0. Usage report отключён.

После нагрузки нужно дождаться опустошения очереди и сверить БД: количество
событий, уникальные ключи, failed/pending/processing и число попыток. Для гонки
дополнительно проверь, что изменённый payload не заменил исходный. Сравни общий
delivered с очередью и histogram count в Prometheus.

Контролируемый прогон 1 декабря 2026 года сохранён в
[benchmarks/2026-12-01/README.md](benchmarks/2026-12-01/README.md) вместе с сырыми JSON.
Генератор, приложение, receiver, БД и мониторинг работали на одной Docker Desktop VM.
Это короткий локальный benchmark с маленьким JSON и receiver без задержек,
а не максимум throughput, внешний сетевой тест или production SLA.
Нагрузочные прогоны не добавлены в CI: там проверяются только синтаксис сценариев
и функциональная корректность, а скорость общего runner не используется как норматив.
