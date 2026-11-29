import http from 'k6/http';
import { check, sleep } from 'k6';

export const options = {
  stages: [
    { duration: '30s', target: 20 }, // Разогрев до 20 виртуальных пользователей
    { duration: '1m', target: 50 },  // Пиковая нагрузка: 50 виртуальных пользователей
    { duration: '30s', target: 0 },  // Плавное снижение нагрузки
  ],
  thresholds: {
    http_req_duration: ['p(95)<1000'], // 95% запросов быстрее 1 сек
    http_req_failed: ['rate<0.05'],    // Доля ошибок меньше 5%
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://api_gateway:8010';

export function setup() {
  const email = `loadtest_${Date.now()}@tpu.ru`;
  const password = 'LoadTestPassword123';

  http.post(
    `${BASE_URL}/auth/register`,
    JSON.stringify({ email: email, password: password, role: 'user' }),
    { headers: { 'Content-Type': 'application/json' } }
  );

  return { email, password };
}

export default function (data) {
  const params = { headers: { 'Content-Type': 'application/json' } };

  // 1. Логин и получение JWT
  const loginRes = http.post(
    `${BASE_URL}/auth/login`,
    JSON.stringify({ email: data.email, password: data.password }),
    params
  );
  check(loginRes, { 'login status 200': (r) => r.status === 200 });

  const token = loginRes.json('access_token');
  const authParams = {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${token}`,
    },
  };

  // 2. Просмотр каталога товаров (проверяет балансировку catalog-1 / catalog-2)
  const prodRes = http.get(`${BASE_URL}/products`, authParams);
  check(prodRes, { 'products status 200': (r) => r.status === 200 });

  // 3. Создание и оплата заказа
  const orderRes = http.post(
    `${BASE_URL}/orders`,
    JSON.stringify({ amount: 4500.0, items: ['Механическая клавиатура'] }),
    authParams
  );
  check(orderRes, { 'order status 200': (r) => r.status === 200 });

  sleep(0.5);
}
