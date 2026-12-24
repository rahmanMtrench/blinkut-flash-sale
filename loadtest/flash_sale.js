import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Gauge, Trend } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const STORE_ID = __ENV.STORE_ID || 'loadtest-store-1';
const PRODUCT_ID = __ENV.PRODUCT_ID || 'loadtest-hot-item-1';
const STOCK = parseInt(__ENV.STOCK || '500', 10);
const USERS = parseInt(__ENV.USERS || '1000', 10);
const VUS = parseInt(__ENV.VUS || '150', 10);
const DURATION = __ENV.DURATION || '45s';

const catalogReadDuration = new Trend('catalog_read_duration', true);
const status200 = new Counter('status_200');
const status409 = new Counter('status_409');
const status429 = new Counter('status_429');
const status5xx = new Counter('status_5xx');
const checkoutConfirmed = new Counter('checkout_confirmed');
const checkoutFailed = new Counter('checkout_failed');
const checkoutCancelled = new Counter('checkout_cancelled');
const oversellCount = new Gauge('oversell_count');
const finalStockGauge = new Gauge('final_available_stock');
const confirmedOrdersTotalGauge = new Gauge('confirmed_orders_total');

export const options = {
  vus: VUS,
  duration: DURATION,
  thresholds: {
    oversell_count: ['value==0'],
    catalog_read_duration: ['p(95)<100'],
    status_5xx: ['count==0'],
  },
};

function recordStatus(res) {
  if (res.status === 200 || res.status === 201 || res.status === 202) {
    status200.add(1);
  } else if (res.status === 409) {
    status409.add(1);
  } else if (res.status === 429) {
    status429.add(1);
  } else if (res.status >= 500 || res.status === 0) {
    status5xx.add(1);
  }
}

export function setup() {
  const payload = JSON.stringify({
    store_id: STORE_ID,
    product_id: PRODUCT_ID,
    stock: STOCK,
    users: USERS,
  });
  const res = http.post(`${BASE_URL}/api/eval/setup`, payload, {
    headers: { 'Content-Type': 'application/json' },
    timeout: '15s',
  });
  check(res, {
    'setup returned 200': (r) => r.status === 200,
  });
  if (res.status !== 200) {
    throw new Error(`POST /api/eval/setup failed (${res.status}): ${res.body}`);
  }
  const parsed = res.json();
  return { users: parsed.users || [] };
}

export default function (data) {
  if (Math.random() < 0.65) {
    const res = http.get(`${BASE_URL}/api/stores/${STORE_ID}/products`, {
      tags: { endpoint: 'catalog_list' },
    });
    catalogReadDuration.add(res.timings.duration);
    recordStatus(res);
    check(res, {
      'catalog status ok or rate-limited': (r) => r.status === 200 || r.status === 429,
    });
    sleep(0.05);
    return;
  }

  const users = data.users;
  if (!users || users.length === 0) {
    return;
  }
  const user = users[(__VU + __ITER - 1) % users.length];
  const authHeaders = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${user.token}`,
  };

  const reserveRes = http.post(
    `${BASE_URL}/api/cart/reserve`,
    JSON.stringify({
      store_id: STORE_ID,
      product_id: PRODUCT_ID,
      quantity: 1,
    }),
    { headers: authHeaders, tags: { endpoint: 'cart_reserve' } }
  );
  recordStatus(reserveRes);
  check(reserveRes, {
    'reserve no 5xx': (r) => r.status < 500 && r.status !== 0,
  });

  if (reserveRes.status !== 200 && reserveRes.status !== 201) {
    sleep(0.05);
    return;
  }

  const reserveBody = reserveRes.json();
  const reservationId = reserveBody && reserveBody.reservation_id;
  if (!reservationId) {
    sleep(0.05);
    return;
  }

  const idempotencyKey = `k6-${__VU}-${__ITER}-${Date.now()}`;
  const checkoutRes = http.post(
    `${BASE_URL}/api/checkout`,
    JSON.stringify({
      reservation_id: reservationId,
      payment_method: 'upi',
    }),
    {
      headers: {
        ...authHeaders,
        'Idempotency-Key': idempotencyKey,
      },
      tags: { endpoint: 'checkout' },
    }
  );
  recordStatus(checkoutRes);
  check(checkoutRes, {
    'checkout no 5xx': (r) => r.status < 500 && r.status !== 0,
  });

  if (checkoutRes.status !== 200 && checkoutRes.status !== 202) {
    sleep(0.05);
    return;
  }

  const chkBody = checkoutRes.json();
  const orderId = (chkBody && (chkBody.id || chkBody.order_id)) || '';
  if (!orderId) {
    return;
  }

  for (let attempt = 0; attempt < 20; attempt++) {
    sleep(0.15);
    const orderRes = http.get(`${BASE_URL}/api/orders/${orderId}`, {
      headers: { Authorization: `Bearer ${user.token}` },
      tags: { endpoint: 'get_order' },
    });
    recordStatus(orderRes);
    if (orderRes.status === 200) {
      const ord = orderRes.json();
      if (ord && ord.status === 'CONFIRMED') {
        checkoutConfirmed.add(1);
        return;
      }
      if (ord && ord.status === 'FAILED') {
        checkoutFailed.add(1);
        return;
      }
      if (ord && ord.status === 'CANCELLED') {
        checkoutCancelled.add(1);
        return;
      }
    }
  }
}

export function teardown() {
  sleep(2);

  let catalogStock = -1;
  const catRes = http.get(`${BASE_URL}/api/stores/${STORE_ID}/products`);
  if (catRes.status === 200) {
    const body = catRes.json();
    const items = (body && body.products) || [];
    for (let i = 0; i < items.length; i++) {
      if (items[i].product_id === PRODUCT_ID) {
        catalogStock = items[i].available_qty;
        break;
      }
    }
  }

  let confirmedOrders = 0;
  let availableStock = catalogStock;
  const statsRes = http.get(
    `${BASE_URL}/api/eval/stats?store_id=${encodeURIComponent(STORE_ID)}&product_id=${encodeURIComponent(PRODUCT_ID)}`
  );
  if (statsRes.status === 200) {
    const st = statsRes.json();
    confirmedOrders = st.confirmed_orders || 0;
    availableStock = st.available_stock;
  }

  const oversell = Math.max(0, confirmedOrders - STOCK);
  oversellCount.add(oversell);
  finalStockGauge.add(availableStock >= 0 ? availableStock : 0);
  confirmedOrdersTotalGauge.add(confirmedOrders);

  console.log(
    `[TEARDOWN] store=${STORE_ID} product=${PRODUCT_ID} seeded=${STOCK} confirmed_orders=${confirmedOrders} inventory_available=${availableStock} catalog_available=${catalogStock} oversell_count=${oversell}`
  );
}
