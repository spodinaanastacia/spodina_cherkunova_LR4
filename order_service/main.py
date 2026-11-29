import os
import uuid
import time
import json
from typing import List, Dict, Optional
import httpx
from fastapi import FastAPI, HTTPException, Header
from pydantic import BaseModel
from aiokafka import AIOKafkaProducer
from prometheus_client import Counter
from observability import setup_observability

app = FastAPI(title="Order Service (Write Side + RBAC + Observability)")
logger, tracer = setup_observability(app, "order_service")

# --- Бизнес-метрики Prometheus (требование ЛР8) ---
ORDERS_CREATED_TOTAL = Counter("orders_created_total", "Total orders created")
ORDERS_PAID_TOTAL = Counter("orders_paid_total", "Total orders paid")
ORDERS_CANCELLED_TOTAL = Counter("orders_cancelled_total", "Total orders cancelled")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
PAYMENT_SERVICE_URL = os.getenv("PAYMENT_SERVICE_URL", "http://payment_service:8007")
NOTIFICATION_SERVICE_URL = os.getenv("NOTIFICATION_SERVICE_URL", "http://notification_service:8004")
KAFKA_TOPIC = "orders-events"
producer: Optional[AIOKafkaProducer] = None


@app.on_event("startup")
async def startup_event():
    global producer
    try:
        producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
        await producer.start()
    except Exception as e:
        logger.warning(f"Kafka недоступна при старте: {e}")


@app.on_event("shutdown")
async def shutdown_event():
    if producer:
        await producer.stop()


EVENT_STORE: Dict[str, List[dict]] = {}


class OrderAggregate:
    def __init__(self, order_id: str):
        self.order_id = order_id
        self.status = None
        self.amount = 0.0
        self.items = []
        self.version = 0

    def apply(self, event: dict):
        self.version = event["version"]
        event_type = event["eventType"]
        payload = event["payload"]
        if event_type == "OrderCreated":
            self.status = "CREATED"
            self.amount = payload.get("amount", 0.0)
            self.items = payload.get("items", [])
        elif event_type == "OrderPaid":
            self.status = "PAID"
        elif event_type == "OrderCancelled":
            self.status = "CANCELLED"


def rehydrate_order(order_id: str) -> OrderAggregate:
    aggregate = OrderAggregate(order_id)
    for event in EVENT_STORE.get(order_id, []):
        aggregate.apply(event)
    return aggregate


async def publish_to_kafka(event: dict):
    if producer:
        try:
            await producer.send_and_wait(KAFKA_TOPIC, json.dumps(event).encode("utf-8"))
        except Exception as e:
            logger.error(f"Ошибка отправки в Kafka: {e}")


class CreateOrderCommand(BaseModel):
    amount: float
    items: List[str]


@app.post("/orders")
async def create_order(
    command: CreateOrderCommand,
    x_user_role: Optional[str] = Header(None),
    x_user_id: Optional[str] = Header(None)
):
    # Явный span для операции создания заказа (требование ЛР8)
    with tracer.start_as_current_span("create_order") as span:
        if x_user_role not in ["user", "admin"]:
            logger.error("Попытка создания заказа без авторизации")
            raise HTTPException(
                status_code=403,
                detail="Forbidden: создание заказа доступно только авторизованным пользователям"
            )

        if command.amount <= 0:
            logger.error(f"Некорректная сумма заказа: {command.amount}")
            raise HTTPException(status_code=400, detail="Сумма заказа должна быть больше 0")

        order_id = str(uuid.uuid4())
        span.set_attribute("order.id", order_id)
        span.set_attribute("order.amount", command.amount)

        event = {
            "eventId": str(uuid.uuid4()),
            "orderId": order_id,
            "eventType": "OrderCreated",
            "payload": {"amount": command.amount, "items": command.items, "userId": x_user_id},
            "timestamp": time.time(),
            "version": 1
        }
        EVENT_STORE[order_id] = [event]
        ORDERS_CREATED_TOTAL.inc()
        await publish_to_kafka(event)
        logger.info(f"Пользователь {x_user_id} создал заказ {order_id} на сумму {command.amount}")

        # Вызываем Payment Service и Notification Service в рамках одного трейса
        async with httpx.AsyncClient() as client:
            pay_resp = await client.post(
                f"{PAYMENT_SERVICE_URL}/pay",
                json={"orderId": order_id, "amount": command.amount},
                timeout=10.0
            )
            if pay_resp.status_code != 200:
                logger.error(f"Ошибка оплаты заказа {order_id}: {pay_resp.text}")
                raise HTTPException(status_code=402, detail="Ошибка при обработке оплаты")

            paid_event = {
                "eventId": str(uuid.uuid4()),
                "orderId": order_id,
                "eventType": "OrderPaid",
                "payload": pay_resp.json(),
                "timestamp": time.time(),
                "version": 2
            }
            EVENT_STORE[order_id].append(paid_event)
            ORDERS_PAID_TOTAL.inc()
            await publish_to_kafka(paid_event)

            await client.post(
                f"{NOTIFICATION_SERVICE_URL}/notify",
                json={"orderId": order_id, "userId": x_user_id, "status": "PAID"},
                timeout=10.0
            )

        return {
            "message": "Заказ успешно создан, оплачен и подтвержден",
            "orderId": order_id,
            "payment": pay_resp.json()
        }


@app.post("/orders/{id}/pay")
async def pay_order(id: str):
    if id not in EVENT_STORE:
        logger.error(f"Заказ {id} не найден при попытке оплаты")
        raise HTTPException(status_code=404, detail="Заказ не найден")

    order = rehydrate_order(id)
    if order.status == "PAID":
        raise HTTPException(status_code=400, detail="Заказ уже оплачен!")
    if order.status == "CANCELLED":
        raise HTTPException(status_code=400, detail="Нельзя оплатить отмененный заказ!")

    event = {
        "eventId": str(uuid.uuid4()),
        "orderId": id,
        "eventType": "OrderPaid",
        "payload": {},
        "timestamp": time.time(),
        "version": order.version + 1
    }
    EVENT_STORE[id].append(event)
    ORDERS_PAID_TOTAL.inc()
    await publish_to_kafka(event)
    logger.info(f"Заказ {id} оплачен")
    return {"message": "Команда на оплату выполнена", "orderId": id}


@app.post("/orders/{id}/cancel")
async def cancel_order(id: str):
    if id not in EVENT_STORE:
        logger.error(f"Заказ {id} не найден при попытке отмены")
        raise HTTPException(status_code=404, detail="Заказ не найден")

    order = rehydrate_order(id)
    if order.status == "CANCELLED":
        raise HTTPException(status_code=400, detail="Заказ уже отменен!")

    event = {
        "eventId": str(uuid.uuid4()),
        "orderId": id,
        "eventType": "OrderCancelled",
        "payload": {},
        "timestamp": time.time(),
        "version": order.version + 1
    }
    EVENT_STORE[id].append(event)
    ORDERS_CANCELLED_TOTAL.inc()
    await publish_to_kafka(event)
    logger.info(f"Заказ {id} отменен")
    return {"message": "Команда на отмену выполнена", "orderId": id}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("PORT", 8005)))
