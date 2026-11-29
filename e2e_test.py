import time
import uuid
import httpx

BASE_URL = "http://localhost:8010"


def run_e2e_test():
    email = f"user_{uuid.uuid4().hex[:6]}@tpu.ru"
    password = "StrongPassword123"

    print("=== ЗАПУСК END-TO-END СЦЕНАРИЯ ===")
    with httpx.Client(base_url=BASE_URL, timeout=15.0) as client:
        # 1. Регистрация пользователя
        r_reg = client.post("/auth/register", json={"email": email, "password": password, "role": "user"})
        assert r_reg.status_code == 200, f"Ошибка регистрации: {r_reg.text}"
        print(f"[1/7] Регистрация успешна: {r_reg.json()}")

        # 2. Логин и получение JWT
        r_login = client.post("/auth/login", json={"email": email, "password": password})
        assert r_login.status_code == 200, f"Ошибка входа: {r_login.text}"
        token = r_login.json()["access_token"]
        headers = {"Authorization": f"Bearer {token}"}
        print(f"[2/7] JWT токен получен: {token[:25]}...")

        # 3. Просмотр товаров
        r_prod = client.get("/products", headers=headers)
        assert r_prod.status_code == 200, f"Ошибка получения каталога: {r_prod.text}"
        products = r_prod.json()["products"]
        first_item = products[0]
        print(f"[3/7] Каталог получен ({len(products)} товаров). Выбран: {first_item['name']} ({first_item['price']} руб.)")

        # 4 & 5. Создание заказа и оплата (с публикацией событий в Kafka)
        r_order = client.post(
            "/orders",
            json={"amount": first_item["price"], "items": [first_item["name"]]},
            headers=headers
        )
        assert r_order.status_code == 200, f"Ошибка создания заказа: {r_order.text}"
        order_data = r_order.json()
        order_id = order_data["orderId"]
        print(f"[4-5/7] Заказ создан и оплачен! orderId={order_id}, tx={order_data['payment']['transactionId']}")

        # Небольшая пауза, чтобы Analytics Service вычитал событие из Kafka
        time.sleep(1.5)

        # 6. Проверка, что статус заказа в Read-модели стал CONFIRMED
        r_check = client.get(f"/orders/{order_id}", headers=headers)
        assert r_check.status_code == 200, f"Заказ не найден в Read-модели: {r_check.text}"
        order_read = r_check.json()
        assert order_read["status"] == "CONFIRMED", f"Ожидался статус CONFIRMED, получен: {order_read['status']}"
        print(f"[6/7] Статус заказа в Read-модели подтвержден: {order_read['status']}")

        # 7. Проверка, что сервис аналитики обновил статистику
        r_stat = client.get("/analytics/summary", headers=headers)
        assert r_stat.status_code == 200, f"Ошибка получения аналитики: {r_stat.text}"
        summary = r_stat.json()
        assert summary["total_orders"] >= 1, "Счетчик заказов в аналитике не обновился!"
        print(f"[7/7] Аналитика обновлена: {summary}")

    print("=== E2E-ТЕСТ УСПЕШНО ПРОЙДЕН! ===")


if __name__ == "__main__":
    run_e2e_test()
