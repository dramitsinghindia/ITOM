// ts/server.test.ts - HTTP integration tests for the TypeScript API server.

import * as http from 'http';
import { createITOMTSApp } from './server';

function check(cond: boolean, msg: string) {
  if (!cond) throw new Error('FAIL: ' + msg);
}

async function reqJson(
  baseUrl: string,
  method: string,
  path: string,
  headers: Record<string, string> = {},
  body?: unknown,
): Promise<{ status: number; data: any; headers: http.IncomingHttpHeaders }> {
  const res = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { 'Content-Type': 'application/json', ...headers },
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  const data = await res.json();
  return { status: res.status, data, headers: Object.fromEntries(res.headers.entries()) };
}

async function main() {
  const app = createITOMTSApp({
    apiKeys: { 'key-t1': 't1', 'key-t2': 't2' },
    requireAuth: true,
    signingSecret: 'test-secret',
  });
  const srv = http.createServer(app.handler);
  await new Promise<void>((resolve) => srv.listen(0, '127.0.0.1', resolve));
  const addr = srv.address() as { port: number };
  const baseUrl = `http://127.0.0.1:${addr.port}`;

  try {
    // 1. Health is public and includes security headers
    const health = await reqJson(baseUrl, 'GET', '/v1/health');
    check(health.status === 200 && health.data.status === 'ok', 'health ok');
    check(health.headers['x-content-type-options'] === 'nosniff', 'security header present');

    // 2. Unauthenticated runbooks fails closed with 401
    const unauth = await reqJson(baseUrl, 'GET', '/v1/runbooks');
    check(unauth.status === 401, 'unauthenticated returns 401');

    // 3. Authenticated runbooks list
    const rbs = await reqJson(baseUrl, 'GET', '/v1/runbooks', { 'X-API-Key': 'key-t1' });
    check(rbs.status === 200 && Array.isArray(rbs.data) && rbs.data.length === 3, 'seeded runbooks returned');

    // 4. Submit runbook needing prod approval -> 202 pending_approval -> approve -> succeeded
    const submit = await reqJson(
      baseUrl,
      'POST',
      '/v1/runs',
      { Authorization: 'Bearer key-t1' },
      {
        runId: 'e2e-run-1',
        runbook: { id: 'rb1' },
        targetCi: { id: 'ci-cart', environment: 'prod' },
        params: { namespace: 'shop', deployment: 'cart' },
        triggeredBy: { id: 'alice', tenantId: 't1', roles: ['runbook:execute'] },
      },
    );
    check(submit.status === 202 && submit.data.state === 'pending_approval', `expected 202 pending_approval, got ${submit.status} ${JSON.stringify(submit.data)}`);

    // Cross-tenant approve attempt is blocked (404)
    const crossApprove = await reqJson(
      baseUrl,
      'POST',
      '/v1/runs/e2e-run-1/approve',
      { 'X-API-Key': 'key-t2' },
      { approver_id: 'mallory', approve: true },
    );
    check(crossApprove.status === 404, 'cross-tenant approval blocked');

    // Valid lead approval
    const approve = await reqJson(
      baseUrl,
      'POST',
      '/v1/runs/e2e-run-1/approve',
      { 'X-API-Key': 'key-t1' },
      { approver_id: 'lead', approve: true, comment: 'LGTM' },
    );
    check(approve.status === 200 && approve.data.accepted === true, 'approval accepted');

    // Poll run status -> succeeded
    let runState = '';
    for (let i = 0; i < 20; i++) {
      const status = await reqJson(baseUrl, 'GET', '/v1/runs/e2e-run-1', { 'X-API-Key': 'key-t1' });
      runState = status.data.state;
      if (runState === 'succeeded') break;
      await new Promise((r) => setTimeout(r, 20));
    }
    check(runState === 'succeeded', `expected run to succeed after approval, got ${runState}`);

    // 5. Audit trail populated
    const audit = await reqJson(baseUrl, 'GET', '/v1/audit?run_id=e2e-run-1', { 'X-API-Key': 'key-t1' });
    check(audit.status === 200 && audit.data.length >= 4, 'audit entries recorded');

    // 6. Service Map + Blast Radius
    const sm = await reqJson(baseUrl, 'GET', '/v1/services/checkout', { 'X-API-Key': 'key-t1' });
    check(sm.status === 200 && sm.data.nodes.length === 6, 'service map view returned');
    const br = await reqJson(baseUrl, 'GET', '/v1/services/checkout/blast-radius?ci_id=db-orders', { 'X-API-Key': 'key-t1' });
    check(br.status === 200 && br.data.blast_radius.includes('svc-checkout'), 'blast radius includes svc-checkout');

    // 7. Glue process-group endpoint (triggers pending_approval run for critical prod DB failover, then approves it)
    const glueRes = await reqJson(
      baseUrl,
      'POST',
      '/v1/glue/process-group',
      { 'X-API-Key': 'key-t1' },
      {
        group_id: 'g-srv-1',
        tenant_id: 't1',
        status: 'open',
        opened_at: new Date().toISOString(),
        last_activity_at: new Date().toISOString(),
        root_cause: { ci_id: 'db-orders', score: 0.91, features: {} },
        alerts: {},
      },
    );
    check(glueRes.status === 200 && glueRes.data.submitted_runs.length === 1, 'glue triggered remediation run');
    const glueRunId = glueRes.data.submitted_runs[0];
    const glueRunBefore = await reqJson(baseUrl, 'GET', `/v1/runs/${glueRunId}`, { 'X-API-Key': 'key-t1' });
    check(glueRunBefore.data.state === 'pending_approval', 'critical prod glue run awaits human approval');
    const glueApprove = await reqJson(
      baseUrl,
      'POST',
      `/v1/runs/${glueRunId}/approve`,
      { 'X-API-Key': 'key-t1' },
      { approver_id: 'lead', approve: true },
    );
    check(glueApprove.status === 200, 'glue run approved');
    let glueState = '';
    for (let i = 0; i < 20; i++) {
      const s = await reqJson(baseUrl, 'GET', `/v1/runs/${glueRunId}`, { 'X-API-Key': 'key-t1' });
      glueState = s.data.state;
      if (glueState === 'succeeded') break;
      await new Promise((r) => setTimeout(r, 20));
    }
    check(glueState === 'succeeded', `expected glue run to succeed after approval, got ${glueState}`);

    console.log('all ts server integration checks passed');
  } finally {
    app.shutdown();
    await new Promise<void>((resolve) => srv.close(() => resolve()));
  }
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
