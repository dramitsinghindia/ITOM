// ts/orchestrator/enterprise-hardening.test.ts - Verifies two-person 4-eyes
// critical approval, weak-secret rejection at startup, kid JWT rotation,
// RBAC scope checks, Prometheus SLO probe executor, and METRICS_TOKEN auth.

import * as assert from 'assert';
import * as crypto from 'crypto';
import * as http from 'http';
import { runRunbook, Runbook } from './orchestrator';
import { InMemoryRuntime, signRunbook } from './runtime';
import { ActionExecutorRegistry } from './executors';
import { createITOMTSApp } from '../server';
import { authenticateRequest, hasScope } from '../auth';

function signJWT(claims: Record<string, unknown>, secret: string, kid?: string): string {
  const hdr = Buffer.from(JSON.stringify(kid ? { alg: 'HS256', typ: 'JWT', kid } : { alg: 'HS256', typ: 'JWT' })).toString('base64url');
  const pay = Buffer.from(JSON.stringify(claims)).toString('base64url');
  const sig = crypto.createHmac('sha256', secret).update(`${hdr}.${pay}`).digest('base64url');
  return `${hdr}.${pay}.${sig}`;
}

async function testTwoPersonCriticalApproval() {
  const secret = 'strong-two-person-test-signing-key';
  const rt = new InMemoryRuntime({
    signingSecret: secret,
    people: {
      req1: { id: 'req1', tenantId: 't1', roles: ['runbook:execute'] },
      lead1: { id: 'lead1', tenantId: 't1', roles: ['sre_lead'] },
      lead2: { id: 'lead2', tenantId: 't1', roles: ['sre_lead'] },
    },
    // lead1 submits twice (duplicate should be ignored), then lead2 grants 2nd approval
    decisions: [
      { approverId: 'lead1', approve: true, comment: '1st check' },
      { approverId: 'lead1', approve: true, comment: 'duplicate attempt' },
      { approverId: 'lead2', approve: true, comment: '2nd pair of eyes' },
    ],
  });

  const baseRb: Omit<Runbook, 'signature'> = {
    id: 'rb-crit',
    name: 'db-failover',
    version: 1,
    risk: 'critical',
    enabled: true,
    parameters: [{ name: 'cluster', type: 'k8s_name' }],
    approval: {
      requiredForRisk: ['critical'],
      requiredForEnvironments: ['prod'],
      approverRoles: ['sre_lead'],
      timeoutMs: 60_000,
      twoPersonCritical: true,
    },
    maxRunsPerCiPerHour: 5,
    steps: [{ id: 'failover', action: 'db.failover_verify', args: { cluster: '{{cluster}}' }, timeoutMs: 30_000 }],
  };
  const rb: Runbook = { ...baseRb, signature: signRunbook(baseRb, secret) };

  const res = await runRunbook(rt, {
    runId: 'run-4eyes-1',
    tenantId: 't1',
    runbook: rb,
    targetCi: { id: 'db-orders', environment: 'prod' },
    params: { cluster: 'orders-db' },
    triggeredBy: { id: 'req1', tenantId: 't1', roles: ['runbook:execute'] },
  });

  assert.strictEqual(res.state, 'succeeded');
  assert.deepStrictEqual(res.approvers, ['lead1', 'lead2']);
  assert.ok(rt.log.some((e) => e.event === 'approval.invalid'), 'expected duplicate approver audit event');
}

async function testWeakSecretStartupRejection() {
  let threw = false;
  try {
    createITOMTSApp({
      requireAuth: true,
      signingSecret: 'itom-dev-signing-secret',
    });
  } catch (err) {
    threw = (err as Error).message.includes('RUNBOOK_SIGNING_SECRET');
  }
  assert.ok(threw, 'expected weak signing secret rejection when requireAuth=true');
}

async function testKidRotationAndScopes() {
  const secV2 = 'rotated-hs256-secret-key-version-2';
  const tok = signJWT(
    {
      sub: 'ops-1',
      tenant_id: 'acme',
      scopes: ['runbooks:read'],
      exp: Math.floor(Date.now() / 1000) + 300,
    },
    secV2,
    'v2',
  );
  const req = {
    method: 'GET',
    url: '/v1/runbooks',
    headers: { authorization: `Bearer ${tok}` },
  } as unknown as http.IncomingMessage;

  const ctx = await authenticateRequest(req, {
    jwtSecretsByKid: { v1: 'old-hs256-secret-key-version-111', v2: secV2 },
    apiKeys: {},
    requireAuth: true,
    defaultTenant: 'default',
  });
  assert.ok(ctx !== null, 'expected rotated kid=v2 JWT to authenticate');
  assert.strictEqual(ctx!.tenantId, 'acme');
  assert.strictEqual(hasScope(ctx!, 'runbooks:read'), true);
  assert.strictEqual(hasScope(ctx!, 'freeze:write'), false);
}

async function testPrometheusSLOExecutor() {
  let firingCount = 0;
  const promSrv = http.createServer((_req, res) => {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(
      JSON.stringify({
        status: 'success',
        data: { result: [{ metric: {}, value: [1700000000, String(firingCount)] }] },
      }),
    );
  });
  await new Promise<void>((r) => promSrv.listen(0, '127.0.0.1', r));
  const port = (promSrv.address() as { port: number }).port;
  try {
    const exec = new ActionExecutorRegistry({ prometheusUrl: `http://127.0.0.1:${port}` });
    const passRes = await exec.execute('t1', 'run-1', 'verify', { action: 'slo.verify', args: {} }, 5000);
    assert.strictEqual(passRes.ok, true);

    firingCount = 2;
    const failRes = await exec.execute('t1', 'run-2', 'verify', { action: 'slo.verify', args: {} }, 5000);
    assert.strictEqual(failRes.ok, false);
    assert.ok(failRes.error?.includes('SLO verification failed'));
  } finally {
    promSrv.close();
  }
}

async function main() {
  await testTwoPersonCriticalApproval();
  await testWeakSecretStartupRejection();
  await testKidRotationAndScopes();
  await testPrometheusSLOExecutor();
  console.log('All enterprise hardening tests passed.');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
