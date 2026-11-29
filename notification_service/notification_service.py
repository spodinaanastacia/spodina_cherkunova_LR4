import os
import time
from typing import Optional
from fastapi import FastAPI
from pydantic import BaseModel
from observability import setup_observability

app = FastAPI(title="Notification Service (Observability)")
logger, tracer = setup_observability(app, "notification_service")


class NotificationRequest(BaseModel):
    orderId: str
    userId: Optional[str] = None
    status: str


@app.post("/notify")
def send_notification(data: NotificationRequest):
    # Явный span для отправки уведомления (требование ЛР8)
    with tracer.start_as_current_span("send_notification") as span:
        span.set_attribute("order.id", data.orderId)
        time.sleep(0.05)
        logger.info(f"Отправлено уведомление пользователю {data.userId} по заказу {data.orderId} (статус: {data.status})")
        return {"status": "SENT", "orderId": data.orderId}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("PORT", 8004)))
