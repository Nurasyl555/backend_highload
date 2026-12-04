import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const status503 = new Counter('http_status_503');
const status429 = new Counter('http_status_429');
const status500 = new Counter('http_status_500');

function uuidv4() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, function (c) {
    const r = (Math.random() * 16) | 0;
    const v = c === 'x' ? r : (r & 0x3) | 0x8;
    return v.toString(16);
  });
}

export const options = {
  scenarios: {
    mixed_workload: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 200),
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: 32,
      maxVUs: 128,
    },
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://task-tracker-svc.tasktracker.svc.cluster.local';

function trackStatus(res) {
  if (res.status === 503) status503.add(1);
  else if (res.status === 429) status429.add(1);
  else if (res.status >= 500) status500.add(1);
}

export default function () {
  const roll = Math.random();
  if (roll < 0.80) {
    // 90% hot active users (1..80) -> realistic dashboard/working set; 10% long tail
    const isHot = Math.random() < 0.90;
    const readUserId = isHot
      ? 1 + Math.floor(Math.random() * 80)
      : 81 + Math.floor(Math.random() * 19920);
    const res = http.get(
      `${BASE_URL}/api/v1/tasks?userId=${readUserId}&status=TODO&createdFrom=2026-11-01T00:00:00Z&createdTo=2026-12-01T00:00:00Z&limit=20`,
      { tags: { op: 'list' } }
    );
    trackStatus(res);
    check(res, { 'list status 200': (r) => r.status === 200 });
  } else {
    // Writes spread across 20,000 users (occasional invalidations on hot set too)
    const writeUserId = 1 + Math.floor(Math.random() * 20000);
    const payload = JSON.stringify({
      user_id: writeUserId,
      title: 'k6 sis4 task',
      description: 'SIS4 cache and outbox benchmark',
      priority: 2,
      deadline: '2026-11-28T12:00:00Z',
    });
    const res = http.post(`${BASE_URL}/api/v1/tasks`, payload, {
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': uuidv4(),
      },
      tags: { op: 'create' },
    });
    trackStatus(res);
    check(res, { 'create status 201': (r) => r.status === 201 });
  }
}
