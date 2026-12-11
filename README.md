# ЛР № 5. Интеграция с OpenTelemetry и Jaeger

Шлюз принимает заявку на учебное оборудование, сервис заявок сохраняет её в SQLite, а сервис оборудования выполняет подбор. OpenTelemetry передаёт контекст через RabbitMQ. Collector отправляет спаны в Jaeger и формирует из них метрики для Prometheus.

## Запуск

```powershell
docker compose up -d --build
docker compose ps
```

| Компонент | Адрес |
| --- | --- |
| Приём заявок | [http://localhost:8083/requests](http://localhost:8083/requests) |
| Jaeger | [http://localhost:16686](http://localhost:16686) |
| Prometheus | [http://localhost:9090](http://localhost:9090) |
| Grafana | [http://localhost:3000](http://localhost:3000) |

Тесты проверяют обработку заявок, AMQP-запросы и связи между спанами в Jaeger.

```powershell
docker compose run --build --rm tests
```

## Проверка в Jaeger

```powershell
foreach ($quantity in 4, 9, 0) {
    $body = @{ equipment_type = 'проектор'; quantity = $quantity } | ConvertTo-Json -Compress
    Invoke-WebRequest -Method Post -Uri http://localhost:8083/requests `
        -ContentType 'application/json; charset=utf-8' -Body ([Text.Encoding]::UTF8.GetBytes($body)) `
        -SkipHttpErrorCheck | Select-Object StatusCode, Content
}
```

В Jaeger выберите сервис `gateway` и операцию `POST /requests`. Запросы на 4 и 9 проекторов возвращают HTTP 202. В спане `select equipment` появятся результаты `matched` и `insufficient_stock`. Запрос с нулевым количеством вернёт HTTP 400. Jaeger хранит трейсы в памяти до перезапуска контейнера.

## Дашборд Grafana

Войдите под именем `admin` с паролем `lab5-local`. Для нового тома пароль можно задать переменной `GRAFANA_ADMIN_PASSWORD` при запуске Compose.

В меню **Dashboards → New → Import** введите номер `19419` и выберите источник **Prometheus**. В дашборде установите **Application** равным `gateway` и **Route** равным `/requests`. После серии запросов на графиках появятся количество запросов, коды ответа и задержки. Импорт сохраняется в томе Grafana. [Шаблон OpenTelemetry APM](https://grafana.com/grafana/dashboards/19419-opentelemetry-apm/)
