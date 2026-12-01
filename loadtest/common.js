import http from 'k6/http';
import { check, sleep } from 'k6';
import { Rate } from 'k6/metrics';

export const base = (__ENV.BASE_URL || 'http://localhost:8080').replace(/\/$/, '');
export const receiver = __ENV.RECEIVER_URL || 'http://receiver:8081/events';
export const unexpected = new Rate('unexpected_responses');
export const tags = ['status', 'method', 'name', 'scenario', 'expected_response'];

export function integer(name, fallback) {
  const value = Number(__ENV[name] || fallback);
  if (!Number.isInteger(value) || value < 1 || value > 10000) throw new Error(`invalid ${name}`);
  return value;
}

export function setupRun() {
  for (let i = 0; i < 30; i++) {
    if (http.get(`${base}/ready`, { timeout: '2s', tags: { name: 'GET /ready' } }).status === 200) {
      return __ENV.RUN_ID || `${Date.now()}-${Math.random().toString(16).slice(2)}`;
    }
    sleep(1);
  }
  throw new Error('API is not ready');
}

export function json(response) {
  try { return response.json(); } catch (_) { return null; }
}

export function post(key, payload, operation, status = 202) {
  const response = http.post(`${base}/api/v1/webhooks`, JSON.stringify({ url: receiver, payload }), {
    headers: { 'Content-Type': 'application/json', 'Idempotency-Key': key },
    tags: { name: 'POST /api/v1/webhooks', operation }, timeout: '5s',
    responseCallback: http.expectedStatuses(status),
  });
  const valid = response.status === status && (status === 409 || typeof (json(response) || {}).id === 'string');
  check(response, { [`${operation}: expected response`]: () => valid });
  unexpected.add(!valid);
  return response;
}

export function get(id, operation) {
  const response = http.get(`${base}/api/v1/webhooks/${id}`, {
    tags: { name: 'GET /api/v1/webhooks/{id}', operation }, timeout: '5s',
    responseCallback: http.expectedStatuses(200),
  });
  const valid = response.status === 200 && (json(response) || {}).id === id;
  check(response, { [`${operation}: expected response`]: () => valid });
  unexpected.add(!valid);
  return response;
}

export function summary(data, filename, metadata) {
  const report = { ...data, metadata: { ...metadata, run_id: __ENV.RUN_ID || 'auto-generated in setup', base_url: base } };
  return {
    [`/results/${filename}`]: JSON.stringify(report, null, 2),
    stdout: JSON.stringify({ test: filename, metrics: data.metrics, thresholds: data.thresholds }, null, 2) + '\n',
  };
}
