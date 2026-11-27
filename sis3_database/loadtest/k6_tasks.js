import http from 'k6/http';
import { check } from 'k6';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

export const options = {
  scenarios: {
    mixed_workload: {
      executor: 'constant-arrival-rate',
      rate: 200,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 32,
      maxVUs: 128,
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<50', 'p(99)<100'],
    http_req_failed: ['rate<0.01'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';

export default function () {
  const userId = 1 + Math.floor(Math.random() * 20000);
  const roll = Math.random();

  if (roll < 0.80) {
    const res = http.get(
      `${BASE_URL}/api/v1/tasks?userId=${userId}&status=TODO&createdFrom=2026-11-01T00:00:00Z&createdTo=2026-12-01T00:00:00Z&limit=20`
    );
    check(res, { 'list status 200': (r) => r.status === 200 });
  } else {
    const payload = JSON.stringify({
      user_id: userId,
      title: `k6 task ${Date.now()}`,
      description: 'SIS3 benchmark task',
      priority: 2,
      deadline: '2026-11-28T12:00:00Z',
    });
    const res = http.post(`${BASE_URL}/api/v1/tasks`, payload, {
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': uuidv4(),
      },
    });
    check(res, { 'create status 201': (r) => r.status === 201 });
  }
}
