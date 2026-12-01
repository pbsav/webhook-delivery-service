import exec from 'k6/execution';
import { sleep } from 'k6';
import { Counter, Gauge, Rate, Trend } from 'k6/metrics';
import { integer, setupRun, post, get, json, summary, tags } from './common.js';

const seconds = integer('DURATION_SECONDS', 20);
const rate = integer('DELIVERY_RPS', 5);
const delivered = new Rate('delivered_events');
const accepted = new Counter('accepted_events');
const completed = new Counter('completed_deliveries');
const inFlight = new Gauge('delivery_iteration_in_flight');
const maxVUs = 50;
const completionThresholds = Object.fromEntries(Array.from({ length: maxVUs }, (_, i) => [`delivery_iteration_in_flight{delivery_vu:${i + 1}}`, ['value==0']]));
const latency = new Trend('event_delivery_ms', true);

export const options = {
  systemTags: tags,
  scenarios: { delivery: { executor: 'constant-arrival-rate', rate, timeUnit: '1s', duration: `${seconds}s`, preAllocatedVUs: 10, maxVUs, gracefulStop: '20s' } },
  thresholds: { unexpected_responses: ['rate==0'], checks: ['rate==1'], delivered_events: ['rate==1'], accepted_events: ['count>0'], completed_deliveries: ['count>0'], dropped_iterations: ['count==0'], event_delivery_ms: ['p(95)<3000'], ...completionThresholds },
};

export function setup() {
  // Инициализируем и неиспользованные VU, чтобы проверить их итоговое состояние.
  for (let vu = 1; vu <= maxVUs; vu++) inFlight.add(0, { delivery_vu: String(vu) });
  return { run: setupRun() };
}

export default function(data) {
  const vu = { delivery_vu: String(exec.vu.idInTest) };
  inFlight.add(1, vu);
  let validDelivery = false;
  try {
    const response = post(`delivery-${data.run}-${exec.scenario.iterationInTest}`, { event: 'load.delivery' }, 'create');
    const id = (json(response) || {}).id;
    if (response.status !== 202 || !id) return;
    accepted.add(1);
    const deadline = Date.now() + 10000;
    while (Date.now() < deadline) {
      const event = json(get(id, 'verify'));
      if (event && event.status === 'delivered') {
        const duration = Date.parse(event.delivered_at) - Date.parse(event.created_at);
        const valid = Number.isFinite(duration) && duration >= 0;
        if (valid) { latency.add(duration); completed.add(1); }
        validDelivery = valid;
        return;
      }
      if (event && event.status === 'failed') return;
      sleep(0.05);
    }
  } finally {
    // При принудительной остановке finally не выполнится: gauge останется равен 1 и провалит порог.
    delivered.add(validDelivery);
    inFlight.add(0, vu);
  }
}

export function handleSummary(data) {
  const acceptedCount = data.metrics.accepted_events?.values.count || 0;
  const completedCount = data.metrics.completed_deliveries?.values.count || 0;
  const interruptedCount = Object.entries(data.metrics).filter(([name]) => name.startsWith('delivery_iteration_in_flight{')).reduce((sum, [, metric]) => sum + metric.values.value, 0);
  const accounting = { accepted: acceptedCount, completed: completedCount, unconfirmed: acceptedCount - completedCount, unfinished_iterations: interruptedCount, matches: acceptedCount > 0 && acceptedCount === completedCount && interruptedCount === 0 };
  return summary(data, 'delivery-summary.json', { duration_seconds: seconds, events_per_second: rate, latency_source: 'PostgreSQL delivered_at minus created_at', observation_poll_ms: 50, delivery_accounting: accounting });
}
