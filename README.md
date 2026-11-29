# Микросервисная платформа электронной коммерции (ЛР №9)

Распределенная система обработки заказов на базе микросервисной архитектуры (Python / FastAPI) с единым API Gateway, брокером событий Apache Kafka, паттернами CQRS / Event Sourcing, балансировкой нагрузки, автоматическим failover и полным стеком Observability.

## Архитектурные компоненты

| Сервис | Порт | Зона ответственности | Технологии |
| :--- | :---: | :--- | :--- |
| `api_gateway` | `8010` | Единая точка входа, проверка JWT, Rate Limiting, Round-Robin балансировка и failover для Catalog | Python, FastAPI, PyJWT, SlowAPI, HTTPX |
| `auth` | `8000` | Регистрация пользователей, хеширование паролей, выдача JWT-токенов | Python, FastAPI, PyJWT, bcrypt |
| `catalog-1` / `catalog-2` | `8001` / `8002` | Управление каталогом товаров с ролевой моделью доступа (RBAC), отказоустойчивый кластер | Python, FastAPI |
| `order_service` | `8005` | Прием команд создания/оплаты/отмены заказов (Write Side), Event Store, публикация событий в Kafka | Python, FastAPI, aiokafka |
| `payment_service` | `8007` | Проведение платежных транзакций и валидация лимитов | Python, FastAPI |
| `notification_service` | `8004` | Отправка уведомлений клиентам по статусам заказов | Python, FastAPI |
| `analytics_service` | `8006` | Построение Read-модели заказов и агрегация статистики продаж из Kafka (Read Side — CQRS) | Python, FastAPI, aiokafka |
| `graphql_gateway` | `8003` | GraphQL-шлюз для гибких клиентских запросов | Python, Strawberry / FastAPI |
| `consul` | `8500` | Service Discovery и реестр микросервисов | HashiCorp Consul |
| `kafka` + `kafka-ui` | `9092` / `8085` | Асинхронная шина событий (`orders-events`) и веб-интерфейс | Apache Kafka (KRaft), Kafka UI |
| `prometheus` | `9090` | Сбор технических и бизнес-метрик (Pull-модель, `/metrics`) | Prometheus |
| `jaeger` | `16686` | Распределенная трассировка запросов (OpenTelemetry OTLP) | Jaeger |
| `loki` + `promtail` | `3100` | Централизованный сбор и индексация JSON-логов контейнеров | Grafana Loki, Promtail |
| `grafana` | `3000` | Единая панель мониторинга (дашборды RPS, Latency, Errors, Explore) | Grafana |

## Инструкция по запуску

### 1. Подготовка окружения
Убедитесь, что в корневой директории рядом с `docker-compose.yml` создан файл `.env`:
```env
JWT_SECRET=super_secret_key_for_lab9_production
GF_ADMIN_PASSWORD=admin
```

### 2. Запуск всей системы одной командой
```bash
docker-compose up --build -d
```
Все сервисы настроены с проверками `healthcheck` и стартуют в строгом порядке зависимостей. Проверить статус можно командой:
```bash
docker-compose ps
```

### 3. Запуск автоматического End-to-End сценария
Скрипт выполняет полный бизнес-процесс (Регистрация -> Логин -> Просмотр каталога -> Создание и оплата заказа -> Проверка статуса `CONFIRMED` -> Проверка аналитики):
```bash
python e2e_test.py
```

### 4. Запуск нагрузочного тестирования (k6)
Тест имитирует работу до 50 виртуальных пользователей в течение 2 минут:
```bash
docker run --rm -i --network=spodina_cherkunova_lr5_app-network -v \${PWD}:/scripts grafana/k6 run /scripts/load_test.js
```

## Полезные ссылки после запуска
* **Swagger UI (API Gateway)**: `http://localhost:8010/docs`
* **Grafana (Дашборды и логи)**: `http://localhost:3000` (`admin` / `admin`)
* **Jaeger UI (Трейсы)**: `http://localhost:16686`
* **Prometheus UI (Метрики)**: `http://localhost:9090`
* **Consul UI (Service Discovery)**: `http://localhost:8500`
* **Kafka UI (Топики событий)**: `http://localhost:8085`
