# Архитектура системы (C4 / UML)

## Схема взаимодействия микросервисов и инфраструктуры

```mermaid
graph LR
    Client[Клиент / k6 / E2E-скрипт] --> GW[API Gateway :8010]
    
    GW -->|HTTP + JWT| Auth[Auth Service :8000]
    GW -->|Round-Robin + Failover| Cat1[Catalog-1 :8001]
    GW -.->|Резервный инстанс| Cat2[Catalog-2 :8002]
    GW -->|HTTP + RBAC| Order[Order Service :8005]
    GW -->|HTTP CQRS Read| Analytics[Analytics Service :8006]

    Order -->|HTTP Оплата| Payment[Payment Service :8007]
    Order -->|HTTP Уведомление| Notif[Notification Service :8004]
    Order -->|События OrderCreated / OrderPaid| Kafka[(Apache Kafka :9092)]
    
    Kafka -->|Подписка orders-events| Analytics
    
    Auth & Cat1 & Cat2 & Order & Payment & Notif & Analytics -.->|Регистрация| Consul[Consul :8500]
    
    subgraph Observability Stack
        Promtail[Promtail] -->|Push JSON Logs| Loki[Loki :3100]
        OTel[OpenTelemetry SDK] -->|OTLP :4318| Jaeger[Jaeger :16686]
        Prom[Prometheus :9090] -->|Pull /metrics| GW & Order & Payment & Analytics
        Grafana[Grafana :3000] --> Prom & Loki & Jaeger
    end
```

## Ключевые архитектурные решения
1. **API Gateway + Failover**: шлюз выполняет проверку JWT-токенов, ограничение частоты запросов (Rate Limiting) и балансировку трафика к сервису каталога по алгоритму Round-Robin с автоматическим переключением на резервный экземпляр (`catalog-2`) при отказе основного (`catalog-1`).
2. **CQRS и Event Sourcing**: запись команд (`POST /orders`) отделена от чтения (`GET /orders/{id}`, `GET /analytics/summary`). Сервис заказов сохраняет неизменяемые события в Event Store и публикует их в топик `orders-events` Apache Kafka, а сервис аналитики асинхронно строит денормализованную Read-модель.
3. **Сквозная наблюдаемость (Observability)**: все сервисы оснащены единым модулем `observability.py`, обеспечивающим трассировку по стандарту W3C Trace Context, экспорт метрик в Prometheus и структурированное JSON-логирование с корреляцией по `trace_id`.
