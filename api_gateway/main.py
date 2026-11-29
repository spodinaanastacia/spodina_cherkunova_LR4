import os
import itertools
from typing import List
import jwt
import httpx
from fastapi import FastAPI, Request, Response, HTTPException, Depends
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from pydantic import BaseModel
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded
from observability import setup_observability

limiter = Limiter(key_func=get_remote_address, headers_enabled=True)

app = FastAPI(title="API Gateway (JWT + Load Balancing + Failover + Observability)")
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

logger, tracer = setup_observability(app, "api_gateway")

JWT_SECRET = os.getenv("JWT_SECRET", "super_secret_key_for_lab9_production")
JWT_ALGORITHM = "HS256"

AUTH_SERVICE_URL = os.getenv("AUTH_SERVICE_URL", "http://auth:8000")
ORDER_SERVICE_URL = os.getenv("ORDER_SERVICE_URL", "http://order_service:8005")
ANALYTICS_SERVICE_URL = os.getenv("ANALYTICS_SERVICE_URL", "http://analytics_service:8006")

# Список инстансов Catalog для балансировки и отказоустойчивости
CATALOG_URLS = [
    u.strip() for u in os.getenv(
        "CATALOG_SERVICE_URLS",
        "http://catalog-1:8001,http://catalog-2:8002"
    ).split(",") if u.strip()
]
catalog_cycle = itertools.cycle(CATALOG_URLS)

security = HTTPBearer()


class RegisterSchema(BaseModel):
    email: str
    password: str
    role: str = "user"


class LoginSchema(BaseModel):
    email: str
    password: str


class ProductSchema(BaseModel):
    name: str
    price: float


class OrderSchema(BaseModel):
    amount: float
    items: List[str]


def verify_jwt_token(credentials: HTTPAuthorizationCredentials = Depends(security)) -> dict:
    token = credentials.credentials
    try:
        return jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="Срок действия токена истек")
    except jwt.InvalidTokenError:
        raise HTTPException(status_code=401, detail="Невалидный токен")


async def forward_request(target_url: str, method: str, json_data: dict = None, user_payload: dict = None) -> Response:
    headers = {"Content-Type": "application/json"}
    if user_payload:
        headers["X-User-Id"] = str(user_payload.get("sub", ""))
        headers["X-User-Role"] = str(user_payload.get("role", ""))

    async with httpx.AsyncClient() as client:
        try:
            resp = await client.request(
                method=method,
                url=target_url,
                json=json_data,
                headers=headers,
                timeout=10.0
            )
            return Response(
                content=resp.content,
                status_code=resp.status_code,
                media_type="application/json"
            )
        except httpx.RequestError as e:
            logger.error(f"Ошибка связи с {target_url}: {str(e)}")
            raise HTTPException(status_code=502, detail=f"Ошибка связи с внутренним сервисом: {str(e)}")


async def forward_to_catalog_with_failover(path: str, method: str, json_data: dict = None, user_payload: dict = None) -> Response:
    """Балансировка Round-Robin между catalog-1 и catalog-2 с автоматическим переключением при сбое"""
    headers = {"Content-Type": "application/json"}
    if user_payload:
        headers["X-User-Id"] = str(user_payload.get("sub", ""))
        headers["X-User-Role"] = str(user_payload.get("role", ""))

    first_choice = next(catalog_cycle)
    ordered_targets = [first_choice] + [u for u in CATALOG_URLS if u != first_choice]

    last_error = None
    async with httpx.AsyncClient() as client:
        for base_url in ordered_targets:
            try:
                resp = await client.request(
                    method=method,
                    url=f"{base_url}{path}",
                    json=json_data,
                    headers=headers,
                    timeout=5.0
                )
                return Response(
                    content=resp.content,
                    status_code=resp.status_code,
                    media_type="application/json"
                )
            except httpx.RequestError as e:
                last_error = e
                logger.warning(f"Инстанс {base_url} недоступен, переключаемся на резервный...")

    raise HTTPException(status_code=502, detail=f"Все инстансы Catalog недоступны: {last_error}")


# --- Маршруты Auth ---
@app.post("/auth/register")
@limiter.limit("10000/minute")
async def proxy_register(request: Request, response: Response, data: RegisterSchema):
    return await forward_request(f"{AUTH_SERVICE_URL}/auth/register", "POST", data.model_dump())


@app.post("/auth/login")
@limiter.limit("10000/minute")
async def proxy_login(request: Request, response: Response, data: LoginSchema):
    return await forward_request(f"{AUTH_SERVICE_URL}/auth/login", "POST", data.model_dump())


# --- Маршруты Catalog (с балансировкой и отказоустойчивостью) ---
@app.get("/products")
@limiter.limit("10000/minute")
async def proxy_get_products(request: Request, response: Response, user: dict = Depends(verify_jwt_token)):
    return await forward_to_catalog_with_failover("/products", "GET", None, user)


@app.post("/products")
@limiter.limit("10000/minute")
async def proxy_create_product(request: Request, response: Response, data: ProductSchema, user: dict = Depends(verify_jwt_token)):
    return await forward_to_catalog_with_failover("/products", "POST", data.model_dump(), user)


# --- Маршруты Order & Read-Model ---
@app.post("/orders")
@limiter.limit("10000/minute")
async def proxy_create_order(request: Request, response: Response, data: OrderSchema, user: dict = Depends(verify_jwt_token)):
    return await forward_request(f"{ORDER_SERVICE_URL}/orders", "POST", data.model_dump(), user)


@app.get("/orders/{order_id}")
@limiter.limit("10000/minute")
async def proxy_get_order(order_id: str, request: Request, response: Response, user: dict = Depends(verify_jwt_token)):
    return await forward_request(f"{ANALYTICS_SERVICE_URL}/orders/{order_id}", "GET", None, user)


@app.post("/orders/{order_id}/pay")
@limiter.limit("10000/minute")
async def proxy_pay_order(order_id: str, request: Request, response: Response, user: dict = Depends(verify_jwt_token)):
    return await forward_request(f"{ORDER_SERVICE_URL}/orders/{order_id}/pay", "POST", None, user)


@app.post("/orders/{order_id}/cancel")
@limiter.limit("10000/minute")
async def proxy_cancel_order(order_id: str, request: Request, response: Response, user: dict = Depends(verify_jwt_token)):
    return await forward_request(f"{ORDER_SERVICE_URL}/orders/{order_id}/cancel", "POST", None, user)


# --- Маршрут Analytics ---
@app.get("/analytics/summary")
@limiter.limit("10000/minute")
async def proxy_analytics_summary(request: Request, response: Response, user: dict = Depends(verify_jwt_token)):
    return await forward_request(f"{ANALYTICS_SERVICE_URL}/analytics/summary", "GET", None, user)


if __name__ == "__main__":
    import uvicorn
    port = int(os.getenv("PORT", 8010))
    uvicorn.run(app, host="0.0.0.0", port=port)
