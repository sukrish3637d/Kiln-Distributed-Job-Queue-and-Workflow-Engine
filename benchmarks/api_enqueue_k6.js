import http from "k6/http";
import { check } from "k6";
import { Counter, Trend } from "k6/metrics";

const BASE_URL = (__ENV.KILN_BASE_URL || "http://127.0.0.1:8000").replace(/\/+$/, "");
const API_KEY = __ENV.KILN_API_KEY || "";
const QUEUE = __ENV.QUEUE || "bench-k6";
const MODE = (__ENV.MODE || "single").toLowerCase();
const BATCH_SIZE = Number.parseInt(__ENV.BATCH_SIZE || "50", 10);
const VUS = Number.parseInt(__ENV.VUS || "20", 10);
const DURATION = __ENV.DURATION || "20s";

if (!API_KEY) {
  throw new Error("KILN_API_KEY environment variable is required.");
}
if (MODE !== "single" && MODE !== "batch") {
  throw new Error(`Invalid MODE='${MODE}'. Expected 'single' or 'batch'.`);
}
if (!Number.isFinite(BATCH_SIZE) || BATCH_SIZE < 1 || BATCH_SIZE > 500) {
  throw new Error(`Invalid BATCH_SIZE='${__ENV.BATCH_SIZE}'. Must be 1..500.`);
}

export const kilnJobsEnqueued = new Counter("kiln_jobs_enqueued");
export const kilnHttpErrors = new Counter("kiln_http_errors");
export const kilnEnqueueDurationMs = new Trend("kiln_enqueue_duration_ms", true);

export const options = {
  vus: VUS,
  duration: DURATION,
  summaryTrendStats: ["avg", "min", "med", "p(90)", "p(95)", "p(99)", "max"],
  thresholds: {
    http_req_failed: ["rate<0.05"],
  },
};

const HEADERS = {
  Authorization: `Bearer ${API_KEY}`,
  "Content-Type": "application/json",
};

const SINGLE_BODY = JSON.stringify({
  queue: QUEUE,
  payload: { bench: "k6", mode: "single" },
  priority: 5,
});

const BATCH_BODY = JSON.stringify({
  jobs: Array.from({ length: BATCH_SIZE }, (_, idx) => ({
    queue: QUEUE,
    payload: { bench: "k6", mode: "batch", index: idx },
    priority: 5,
  })),
});

export default function () {
  const url = MODE === "batch" ? `${BASE_URL}/v1/jobs:batch` : `${BASE_URL}/v1/jobs`;
  const body = MODE === "batch" ? BATCH_BODY : SINGLE_BODY;

  const res = http.post(url, body, { headers: HEADERS });
  kilnEnqueueDurationMs.add(res.timings.duration);

  const ok = check(res, {
    "status is 200 or 201": (r) => r.status === 200 || r.status === 201,
  });

  if (ok) {
    kilnJobsEnqueued.add(MODE === "batch" ? BATCH_SIZE : 1);
  } else {
    kilnHttpErrors.add(1);
  }
}

export function handleSummary(data) {
  const durationS = (data.state && data.state.testRunDurationMs ? data.state.testRunDurationMs : 0) / 1000.0;
  const reqMetric = data.metrics.http_reqs ? data.metrics.http_reqs.values : {};
  const durMetric = data.metrics.http_req_duration ? data.metrics.http_req_duration.values : {};
  const jobsMetric = data.metrics.kiln_jobs_enqueued ? data.metrics.kiln_jobs_enqueued.values : {};
  const errMetric = data.metrics.kiln_http_errors ? data.metrics.kiln_http_errors.values : {};

  const totalReqs = reqMetric.count || 0;
  const rps = durationS > 0 ? totalReqs / durationS : (reqMetric.rate || 0);
  const totalJobs = jobsMetric.count || 0;
  const jobsPerSec = durationS > 0 ? totalJobs / durationS : (jobsMetric.rate || 0);
  const errCount = errMetric.count || 0;
  const errRatePct = totalReqs > 0 ? (errCount / totalReqs) * 100.0 : 0.0;

  const p50 = durMetric.med ?? durMetric["p(50)"] ?? 0;
  const p95 = durMetric["p(95)"] ?? 0;
  const p99 = durMetric["p(99)"] ?? 0;

  const summaryObj = {
    mode: MODE,
    vus: VUS,
    duration_s: Number(durationS.toFixed(3)),
    batch_size: MODE === "batch" ? BATCH_SIZE : 1,
    total_requests: totalReqs,
    requests_per_sec: Number(rps.toFixed(2)),
    total_jobs: totalJobs,
    jobs_per_sec: Number(jobsPerSec.toFixed(2)),
    latency_ms: {
      p50: Number(p50.toFixed(2)),
      p95: Number(p95.toFixed(2)),
      p99: Number(p99.toFixed(2)),
    },
    errors: errCount,
    error_rate_pct: Number(errRatePct.toFixed(4)),
  };

  const textSummary = [
    `=== Kiln k6 Summary (mode=${MODE}, vus=${VUS}, duration=${durationS.toFixed(2)}s) ===`,
    `  requests:  ${totalReqs} (${rps.toFixed(2)} req/s)`,
    `  enqueued:  ${totalJobs} (${jobsPerSec.toFixed(2)} jobs/s)`,
    `  latency:   p50=${p50.toFixed(2)}ms  p95=${p95.toFixed(2)}ms  p99=${p99.toFixed(2)}ms`,
    `  errors:    ${errCount} (${errRatePct.toFixed(4)}%)`,
    `K6_JSON_SUMMARY=${JSON.stringify(summaryObj)}`,
  ].join("\n");

  return {
    stdout: `${textSummary}\n`,
  };
}
