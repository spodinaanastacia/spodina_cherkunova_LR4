import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Dict
import bcrypt
import jwt
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from observability import setup_observability

app = FastAPI(title="Auth Service (JWT + Bcrypt + Observability)")
logger, tracer = setup_observability(app, "auth_service")

JWT_SECRET = os.getenv("JWT_SECRET")
if not JWT_SECRET:
    raise RuntimeError("Критическая ошибка: переменная окружения JWT_SECRET не задана!")

JWT_ALGORITHM = "HS256"

# In-memory база пользователей: {email: {id, email, password_hash, role}}
USERS_DB: Dict[str, dict] = {}


class RegisterRequest(BaseModel):
    email: str
    password: str
    role: str = "user"


class LoginRequest(BaseModel):
    email: str
    password: str


def hash_password(plain_password: str) -> str:
    salt = bcrypt.gensalt()
    hashed = bcrypt.hashpw(plain_password.encode("utf-8"), salt)
    return hashed.decode("utf-8")


def verify_password(plain_password: str, hashed_password: str) -> bool:
    return bcrypt.checkpw(
        plain_password.encode("utf-8"),
        hashed_password.encode("utf-8")
    )


@app.post("/auth/register")
def register_user(data: RegisterRequest):
    if data.email in USERS_DB:
        logger.warning(f"Попытка повторной регистрации email: {data.email}")
        raise HTTPException(status_code=400, detail="Пользователь с таким email уже существует")
    
    if data.role not in ["user", "admin"]:
        logger.error(f"Указана некорректная роль при регистрации: {data.role}")
        raise HTTPException(status_code=400, detail="Роль должна быть 'user' или 'admin'")

    user_id = f"user-{str(uuid.uuid4())[:8]}"
    
    USERS_DB[data.email] = {
        "id": user_id,
        "email": data.email,
        "password_hash": hash_password(data.password),
        "role": data.role
    }
    
    logger.info(f"Зарегистрирован пользователь {data.email} (id={user_id}, role={data.role})")
    return {
        "message": "Пользователь успешно зарегистрирован",
        "userId": user_id,
        "role": data.role
    }


@app.post("/auth/login")
def login_user(data: LoginRequest):
    user = USERS_DB.get(data.email)
    
    if not user or not verify_password(data.password, user["password_hash"]):
        logger.error(f"Неудачная попытка входа для email: {data.email}")
        raise HTTPException(status_code=401, detail="Неверный email или пароль")

    expiration = datetime.now(timezone.utc) + timedelta(hours=1)
    payload = {
        "sub": user["id"],
        "role": user["role"],
        "exp": expiration
    }
    
    token = jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)
    
    logger.info(f"Выдан JWT для {data.email} (роль: {user['role']})")
    return {
        "access_token": token,
        "token_type": "bearer"
    }


if __name__ == "__main__":
    import uvicorn
    port = int(os.getenv("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)
