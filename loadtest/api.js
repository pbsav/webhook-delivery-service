import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';
import { integer, setupRun, post, get, json, summary, tags } from './common.js';

const seconds = integer('DURATION_SECONDS', 30);
const writes = integer('CREATE_RPS', 10);
const reads = integer('READ_RPS', 40);
const created = new Counter('created_events');
const readCount = new Counter('read_operations');
const createMs = new Trend('api_create_ms', true);
const readMs = new Trend('api_read_ms', true);

export const options = {
  systemTags: tags,
  scenarios: {
    creates: { executor: 'constant-arrival-rate', exec: 'createEvent', rate: writes, timeUnit: '1s', duration: `${seconds}s`, preAllocatedVUs: 20, maxVUs: 100 },
    reads: { executor: 'constant-arrival-rate', exec: 'readEvent', rate: reads, timeUnit: '1s', duration: `${seconds}s`, preAllocatedVUs: 10, maxVUs: 100 },
  },
  thresholds: {
    unexpected_responses: ['rate==0'],
    checks: ['rate==1'],
    dropped_iterations: ['count==0'],
    api_create_ms: ['p(95)<1000'],
    api_read_ms: ['p(95)<500'],
  },
};

export function setup() {
  const run = setupRun();
  const ids = [];
  for (let i = 0; i < 50; i++) {
    const response = post(`seed-${run}-${i}`, { event: 'seed', index: i }, 'seed');
    const id = (json(response) || {}).id;
    if (!id) throw new Error('cannot seed read events');
    ids.push(id);
  }
  return { run, ids };
}

export function createEvent(data) {
  const n = exec.scenario.iterationInTest;
  const response = post(`api-${data.run}-${n}`, { event: 'load.created', sequence: n }, 'create');
  createMs.add(response.timings.duration);
  if (response.status === 202) created.add(1);
}

export function readEvent(data) {
  const id = data.ids[exec.scenario.iterationInTest % data.ids.length];
  const response = get(id, 'read');
  readMs.add(response.timings.duration);
  if (response.status === 200) readCount.add(1);
}

export function handleSummary(data) {
  return summary(data, 'api-summary.json', { duration_seconds: seconds, create_rps: writes, read_rps: reads, seed_events: 50 });
}
