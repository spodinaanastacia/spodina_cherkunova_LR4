import os
import time
import uuid
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from observability import setup_observability

app = FastAPI(title="Payment Service (Observability)")
logger, tracer = setup_observability(app, "payment_service")


class PaymentRequest(BaseModel):
    orderId: str
    amount: float


@app.post("/pay")
def process_payment(data: PaymentRequest):
    # Явный span для обработки оплаты (требование ЛР8)
    with tracer.start_as_current_span("process_payment") as span:
        span.set_attribute("order.id", data.orderId)
        span.set_attribute("payment.amount", data.amount)

        # Имитация задержки шлюза оплаты (чтобы в Jaeger было видно, на какой span ушло больше времени)
        time.sleep(0.15)

        if data.amount > 100000:
            logger.error(f"Отклонена оплата для заказа {data.orderId}: превышен лимит ({data.amount})")
            raise HTTPException(status_code=400, detail="Превышен лимит разовой транзакции")

        transaction_id = str(uuid.uuid4())
        logger.info(f"Оплата заказа {data.orderId} на сумму {data.amount} успешно проведена (tx={transaction_id})")
        return {
            "status": "COMPLETED",
            "orderId": data.orderId,
            "transactionId": transaction_id
        }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("PORT", 8007)))
import os
import time
import uuid
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from observability import setup_observability

app = FastAPI(title="Payment Service (Observability)")
logger, tracer = setup_observability(app, "payment_service")


class PaymentRequest(BaseModel):
    orderId: str
    amount: float


@app.post("/pay")
def process_payment(data: PaymentRequest):
    # Явный span для обработки оплаты (требование ЛР8)
    with tracer.start_as_current_span("process_payment") as span:
        span.set_attribute("order.id", data.orderId)
        span.set_attribute("payment.amount", data.amount)

        # Имитация задержки шлюза оплаты (чтобы в Jaeger было видно, на какой span ушло больше времени)
        time.sleep(0.15)

        if data.amount > 100000:
            logger.error(f"Отклонена оплата для заказа {data.orderId}: превышен лимит ({data.amount})")
            raise HTTPException(status_code=400, detail="Превышен лимит разовой транзакции")

        transaction_id = str(uuid.uuid4())
        logger.info(f"Оплата заказа {data.orderId} на сумму {data.amount} успешно проведена (tx={transaction_id})")
        return {
            "status": "COMPLETED",
            "orderId": data.orderId,
            "transactionId": transaction_id
        }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("PORT", 8007)))
