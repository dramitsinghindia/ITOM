// scripts/load-test.mjs - Concurrent alert-storm load & compression benchmark.
// Usage: node scripts/load-test.mjs [pipelineUrl] [concurrency] [batchesPerWorker]

const PIPELINE_URL = process.argv[2] ?? process.env.PIPELINE_URL ?? 'http://localhost:8080';
const CONCURRENCY = Number(process.argv[3] ?? 10);
const BATCHES = Number(process.argv[4] ?? 20);
const TENANT_ID = process.env.TENANT_ID ?? 'loadtest';

async function worker(id, latencies) {
  const nodes = ['app-cart', 'app-pay', 'app-catalog', 'db-orders', 'svc-checkout'];
  for (let b = 0; b < BATCHES; b++) {
    const batch = nodes.map((node, i) => ({
      source_system: 'prometheus',
      node,
      check_name: `LoadCheck-${i}`,
      event_class: node === 'db-orders' ? 'availability' : 'latency',
      severity: i % 2 === 0 ? 'critical' : 'major',
      summary: `Synthetic load event worker=${id} batch=${b}`,
    }));
    const t0 = performance.now();
    const res = await fetch(`${PIPELINE_URL}/v1/events`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Tenant-ID': TENANT_ID },
      body: JSON.stringify(batch),
    });
    const dt = performance.now() - t0;
    if (!res.ok) {
      throw new Error(`HTTP ${res.status}: ${await res.text()}`);
    }
    latencies.push(dt);
  }
}

function pct(sorted, p) {
  return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))];
}

async function main() {
  const latencies = [];
  const start = performance.now();
  await Promise.all(Array.from({ length: CONCURRENCY }, (_, i) => worker(i, latencies)));
  const totalSec = (performance.now() - start) / 1000;
  latencies.sort((a, b) => a - b);

  const totalEvents = CONCURRENCY * BATCHES * 5;
  const metrics = await fetch(`${PIPELINE_URL}/v1/metrics`, { headers: { 'X-Tenant-ID': TENANT_ID } }).then((r) => r.json());
  console.log(JSON.stringify({
    total_events: totalEvents,
    duration_sec: Number(totalSec.toFixed(2)),
    throughput_events_per_sec: Math.round(totalEvents / totalSec),
    latency_ms_p50: Number(pct(latencies, 50).toFixed(2)),
    latency_ms_p95: Number(pct(latencies, 95).toFixed(2)),
    latency_ms_p99: Number(pct(latencies, 99).toFixed(2)),
    pipeline_metrics: metrics,
  }, null, 2));
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
