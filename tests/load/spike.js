// Invoke via scripts/run-drill.py. Per-ID JSONL evidence crosses isolated k6 VUs;
// no growing array of IDs in setup(), no IDs as high-cardinality metric labels.
import http from 'k6/http';
import { sleep } from 'k6';
import exec from 'k6/execution';
import { Counter, Rate } from 'k6/metrics';

const BASE = __ENV.BASE_URL.replace(/\/$/, '');
const OVER = __ENV.DRILL_MODE === 'overload';
const SLO = Number(__ENV.SUBMIT_P95_MS || 500);
const RATE = OVER ? Number(__ENV.OVERLOAD_RATE || 100) : 50;
const body = JSON.stringify({handler: 'sleep', payload: {
  seconds: Number(__ENV.HANDLER_SECONDS || 0.25), pad: 'x'.repeat(1000),
}});
const invalid = new Rate('invalid_reply');
const accepted = new Counter('accepted');
const rejected = new Counter('overload');
const admin = {Authorization: `Bearer ${__ENV.ADMIN_TOKEN}`};
const ref = '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}';
const uuid = new RegExp(`^${ref}$`, 'i');

function arrival(rate, duration, startTime) {
  return {executor: 'constant-arrival-rate', exec: 'submit', rate, timeUnit: '1s',
    duration, startTime, preAllocatedVUs: Math.max(12, Math.ceil(rate / 2)),
    maxVUs: Math.max(50, rate * 3), gracefulStop: '8s'};
}
export const options = {
  scenarios: {
    warm: arrival(5, '60s', '0s'), burst: arrival(RATE, '60s', '60s'),
    recover: arrival(5, '300s', '120s'),
    observe: {executor: 'constant-vus', vus: 1, duration: '420s', exec: 'observe', gracefulStop: '0s'},
  },
  thresholds: {
    dropped_iterations: ['count==0'],
    invalid_reply: ['rate==0'],
    'http_req_duration{name:submit}': [`p(95)<${SLO}`],
    'http_req_waiting{name:submit}': [`p(95)<${SLO}`],
    ...(OVER ? {overload: ['count>0']} : {'accepted{phase:burst}': ['count==3000']}),
  },
};

function event(obj) {
  console.log(JSON.stringify({...obj, t: exec.instance.currentTestRunDuration / 1000, unix_ms: Date.now()}));
}
export function submit() {
  const phase = exec.scenario.name;
  const seq = exec.scenario.iterationInTest;
  // Some k6 versions can schedule one extra boundary iteration. Offer exactly the contract.
  if (seq >= {warm: 300, burst: RATE * 60, recover: 1500}[phase]) return;
  const key = `${__ENV.RUN_ID}-${phase}-${seq}`;
  const r = http.post(BASE + '/jobs', body, {timeout: '6s', redirects: 0, tags: {name: 'submit', phase},
    headers: {'Content-Type': 'application/json', Authorization: `Bearer ${__ENV.API_TOKEN}`, 'Idempotency-Key': key}});
  let id = null, valid = false, shed = false;
  if (r.status === 202) {
    try {
      id = r.json('id');
      valid = uuid.test(id) && r.json('status_url') === `/jobs/${id}`;
    } catch (_) { /* invalid 202 remains a failed threshold */ }
  } else if (OVER && (r.status === 503 || r.status === 429)) {
    shed = /^[1-9]\d*$/.test(r.headers['Retry-After'] || '');
    valid = shed;
  }
  invalid.add(!valid);
  accepted.add(valid && !!id ? 1 : 0, {phase});
  rejected.add(shed ? 1 : 0, {phase});
  const reason = ({'submission capacity busy': 'intake_concurrency', 'intake busy': 'http_concurrency',
    'queue intake temporarily paused': 'watermark_or_stale_sample', 'caller submission quota exceeded': 'caller_rate',
    'storage temporarily unavailable': 'db_unavailable'});
  let why;
  try { if (r.status !== 202) why = reason[r.json('detail')] || 'other'; } catch (_) { why = 'unknown'; }
  event({kind: 'submit', phase, seq, key, status: r.status, id, valid, retry_after: r.headers['Retry-After'], why});
}

export function observe() {
  const read = (path, name) => http.get(BASE + path, {headers: admin, timeout: '3s', redirects: 0, tags: {name}});
  const r = read('/queue/depth', 'depth');
  let depth = null;
  try { if (r.status === 200) depth = r.json(); } catch (_) { /* report invalid sample */ }
  let valid = depth && ['ready', 'delayed', 'running'].every(k => Number.isInteger(depth[k]) && depth[k] >= 0)
    && Object.prototype.hasOwnProperty.call(depth, 'oldest_ready_seconds');
  let metrics;
  if (exec.scenario.iterationInTest % 5 === 0) {
    const m = read('/metrics', 'metrics');
    metrics = {};
    for (const line of String(m.body || '').split('\n')) {
      const match = /^(jobqueue_[^\s]+)\s+([^\s]+)$/.exec(line);
      if (match) metrics[match[1]] = match[2];
    }
    valid = valid && m.status === 200 && 'jobqueue_completion_rate' in metrics
      && 'jobqueue_queue_wait_seconds{quantile="0.95"}' in metrics
      && 'jobqueue_pool_wait_seconds_total{pool="submissions"}' in metrics;
  }
  invalid.add(!valid);
  event({kind: 'sample', depth, metrics, valid: !!valid});
  sleep(1);
}
