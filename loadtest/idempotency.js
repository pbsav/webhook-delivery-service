import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';
import { base, receiver, setupRun, post, json, summary, tags, unexpected } from './common.js';

const created = new Counter('new_events');
const replayed = new Counter('replayed_events');
const conflicts = new Counter('conflicting_requests');

export const options = {
  systemTags: tags,
  scenarios: { race: { executor: 'shared-iterations', vus: 20, iterations: 100, maxDuration: '30s' } },
  thresholds: { new_events: ['count==1'], replayed_events: ['count==99'], conflicting_requests: ['count==100'], unexpected_responses: ['rate==0'], checks: ['rate==1'] },
};

export function setup() { return { run: setupRun() }; }

export default function(data) {
  const key = `race-${data.run}`;
  // При гонке на одном ключе ожидаем и создание (202), и повтор (200).
  const response = http.post(`${base}/api/v1/webhooks`, JSON.stringify({ url: receiver, payload: { event: 'idempotency.race', value: 1 } }), {
    headers: { 'Content-Type': 'application/json', 'Idempotency-Key': key }, timeout: '5s',
    tags: { name: 'POST /api/v1/webhooks', operation: 'race' }, responseCallback: http.expectedStatuses(200, 202),
  });
  const valid = (response.status === 202 || response.status === 200) && typeof (json(response) || {}).id === 'string';
  check(response, { 'same key returns existing event': () => valid });
  unexpected.add(!valid);
  if (response.status === 202) created.add(1);
  if (response.status === 200) replayed.add(1);
  const conflict = post(key, { event: 'idempotency.race', value: 2 }, 'conflict', 409);
  if (conflict.status === 409) conflicts.add(1);
}

export function handleSummary(data) { return summary(data, 'idempotency-summary.json', { vus: 20, iterations: 100, requests_per_iteration: 2 }); }
