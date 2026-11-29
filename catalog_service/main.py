import os
import uuid
from typing import Optional
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel
from observability import setup_observability

app = FastAPI(title="Catalog Service (RBAC Protected + Observability)")
logger, tracer = setup_observability(app, os.getenv("INSTANCE_NAME", "catalog_service"))

PRODUCTS_DB = [
    {"id": "prod-1", "name": "Ноутбук", "price": 55000.0},
    {"id": "prod-2", "name": "Механическая клавиатура", "price": 4500.0}
]


class ProductCreate(BaseModel):
    name: str
    price: float


@app.get("/products")
def get_products(x_user_role: Optional[str] = Header(None)):
    if x_user_role not in ["user", "admin"]:
        logger.warning("Отказ в доступе к просмотру каталога: отсутствует валидная роль")
        raise HTTPException(status_code=403, detail="Forbidden: требуется авторизация")
    logger.info("Запрошен список товаров из каталога")
    return {"products": PRODUCTS_DB}


@app.post("/products")
def create_product(
    product: ProductCreate,
    x_user_role: Optional[str] = Header(None),
    x_user_id: Optional[str] = Header(None)
):
    if x_user_role != "admin":
        logger.error(f"RBAC отказ: пользователь {x_user_id} с ролью '{x_user_role}' пытался создать товар")
        raise HTTPException(status_code=403, detail="Forbidden: admin only")

    new_product = {
        "id": f"prod-{str(uuid.uuid4())[:6]}",
        "name": product.name,
        "price": product.price,
        "created_by": x_user_id
    }
    PRODUCTS_DB.append(new_product)
    
    logger.info(f"Админ {x_user_id} добавил товар: {product.name} (id={new_product['id']})")
    return {"message": "Товар успешно создан", "product": new_product}


@app.delete("/products/{product_id}")
def delete_product(
    product_id: str,
    x_user_role: Optional[str] = Header(None)
):
    if x_user_role != "admin":
        logger.error(f"RBAC отказ при удалении товара {product_id}: роль '{x_user_role}'")
        raise HTTPException(status_code=403, detail="Forbidden: admin only")

    global PRODUCTS_DB
    PRODUCTS_DB = [p for p in PRODUCTS_DB if p["id"] != product_id]
    logger.info(f"Товар {product_id} удален из каталога")
    return {"message": f"Товар {product_id} удален"}


if __name__ == "__main__":
    import uvicorn
    port = int(os.getenv("PORT", 8001))
    uvicorn.run(app, host="0.0.0.0", port=port)
