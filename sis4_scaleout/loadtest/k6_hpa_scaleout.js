import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const status503 = new Counter('http_status_503');
const status429 = new Counter('http_status_429');

function uuidv4() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, function (c) {
    const r = (Math.random() * 16) | 0;
    const v = c === 'x' ? r : (r & 0x3) | 0x8;
    return v.toString(16);
  });
}

export const options = {
  scenarios: {
    hpa_ramp: {
      executor: 'ramping-arrival-rate',
      startRate: 150,
      timeUnit: '1s',
      preAllocatedVUs: 48,
      maxVUs: 200,
      stages: [
        { target: 300, duration: '20s' },
        { target: 600, duration: '35s' },
        { target: 900, duration: '35s' },
        { target: 200, duration: '15s' },
      ],
    },
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://task-tracker-svc.tasktracker.svc.cluster.local';

export default function () {
  const roll = Math.random();
  if (roll < 0.80) {
    const isHot = Math.random() < 0.90;
    const readUserId = isHot
      ? 1 + Math.floor(Math.random() * 80)
      : 81 + Math.floor(Math.random() * 19920);
    const res = http.get(
      `${BASE_URL}/api/v1/tasks?userId=${readUserId}&status=TODO&createdFrom=2026-11-01T00:00:00Z&createdTo=2026-12-01T00:00:00Z&limit=20`,
      { tags: { op: 'list' } }
    );
    if (res.status === 503) status503.add(1);
    if (res.status === 429) status429.add(1);
    check(res, { 'list ok': (r) => r.status === 200 });
  } else {
    const writeUserId = 1 + Math.floor(Math.random() * 20000);
    const payload = JSON.stringify({
      user_id: writeUserId,
      title: 'HPA load task',
      description: 'SIS4 HPA scale-out stress test',
      priority: 1,
      deadline: '2026-11-28T12:00:00Z',
    });
    const res = http.post(`${BASE_URL}/api/v1/tasks`, payload, {
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': uuidv4(),
      },
      tags: { op: 'create' },
    });
    if (res.status === 503) status503.add(1);
    if (res.status === 429) status429.add(1);
    check(res, { 'create ok': (r) => r.status === 201 });
  }
}
