// ts/orchestrator/durable-store.test.ts - Tests for hash-chained audit,
// durable snapshots, Ed25519 signatures, and SSRF webhook guard.

import * as crypto from 'crypto';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { DurableStore, verifyAuditChain } from './durable-store';
import { InMemoryRuntime, signRunbookEd25519 } from './runtime';
import { runRunbook, Runbook } from './orchestrator';
import { OrchestratorAPI } from './orchestrator-api';
import { isPrivateHost } from './executors';
import { JWKSStore, verifyRS256JWT } from '../auth';

function check(cond: boolean, msg: string) {
  if (!cond) throw new Error('FAIL: ' + msg);
}

async function main() {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'itom-store-'));

  try {
    // 1. Ed25519 asymmetric runbook signing + durable hash-chained audit
    const { publicKey, privateKey } = crypto.generateKeyPairSync('ed25519', {
      publicKeyEncoding: { type: 'spki', format: 'pem' },
      privateKeyEncoding: { type: 'pkcs8', format: 'pem' },
    });

    const baseRb: Omit<Runbook, 'signature'> = {
      id: 'rb-ed',
      name: 'ed-restart',
      version: 1,
      risk: 'low',
      enabled: true,
      parameters: [],
      approval: { requiredForRisk: ['high', 'critical'], requiredForEnvironments: ['prod'], approverRoles: ['sre_lead'], timeoutMs: 60_000 },
      maxRunsPerCiPerHour: 5,
      steps: [{ id: 's1', action: 'cache.flush', args: {}, timeoutMs: 10_000 }],
    };
    const signedRb: Runbook = { ...baseRb, signature: signRunbookEd25519(baseRb, privateKey) };

    const api1 = new OrchestratorAPI({
      asyncApprovals: true,
      useWallClock: true,
      ed25519PublicKey: publicKey,
      dataDir: tmpDir,
    });
    api1.upsertRunbook(signedRb);

    const res = await api1.submitRun({
      runId: 'ed-run-1',
      tenantId: 't1',
      runbook: signedRb,
      targetCi: { id: 'ci-cache', environment: 'staging' },
      params: {},
      triggeredBy: { id: 'alice', tenantId: 't1', roles: ['runbook:execute'] },
    });
    check(res.state === 'succeeded', 'Ed25519 runbook executed');
    check(api1.verifyAuditChain().valid === true, 'audit hash chain valid');

    // Tamper detection check
    const storeCopy = new DurableStore(tmpDir);
    check(storeCopy.verifyAudit().valid, 'reloaded audit log from disk is valid');
    const tampered = storeCopy.auditLog.map((e) => ({ ...e }));
    tampered[0].actor = 'attacker';
    check(!verifyAuditChain(tampered).valid, 'tampered audit entry detected');

    // Snapshot reload preserves runbooks and runs across restarts
    const api2 = new OrchestratorAPI({
      asyncApprovals: true,
      useWallClock: true,
      ed25519PublicKey: publicKey,
      dataDir: tmpDir,
    });
    check(api2.getRunbook('rb-ed')?.name === 'ed-restart', 'runbook reloaded from snapshot');
    check(api2.getRunStatus('ed-run-1', 't1')?.state === 'succeeded', 'run reloaded from snapshot');

    // Forged Ed25519 signature rejected
    const rtForged = new InMemoryRuntime({ ed25519PublicKey: publicKey });
    const forgedRes = await runRunbook(rtForged, {
      runId: 'forged-1',
      tenantId: 't1',
      runbook: { ...signedRb, signature: 'ed25519:AAAA' },
      targetCi: { id: 'ci-cache', environment: 'staging' },
      params: {},
      triggeredBy: 'auto',
    });
    check(forgedRes.state === 'rejected', 'forged Ed25519 signature rejected');

    // SSRF guard check
    check(isPrivateHost('127.0.0.1') && isPrivateHost('169.254.169.254') && !isPrivateHost('hooks.example.com'), 'SSRF private host detection');

    // Crash-safe resumption of pending_approval workflow across OrchestratorAPI restarts
    const resumeDir = fs.mkdtempSync(path.join(os.tmpdir(), 'itom-resume-'));
    try {
      const prodRb: Runbook = {
        ...baseRb,
        id: 'rb-prod-resume',
        risk: 'high',
        signature: signRunbookEd25519({ ...baseRb, id: 'rb-prod-resume', risk: 'high' }, privateKey),
      };
      const apiA = new OrchestratorAPI({ asyncApprovals: true, useWallClock: true, ed25519PublicKey: publicKey, dataDir: resumeDir });
      apiA.upsertRunbook(prodRb);
      const started = await apiA.startRun({
        runId: 'resume-run-1',
        tenantId: 't1',
        runbook: prodRb,
        targetCi: { id: 'db-orders', environment: 'prod' },
        params: {},
        triggeredBy: { id: 'alice', tenantId: 't1', roles: ['runbook:execute'] },
      });
      check(started.state === 'pending_approval', 'started run awaits approval');
      apiA.shutdown(); // simulates pod shutdown while pending approval

      const apiB = new OrchestratorAPI({ asyncApprovals: true, useWallClock: true, ed25519PublicKey: publicKey, dataDir: resumeDir });
      const approved = await apiB.decide('resume-run-1', { approverId: 'lead', approve: true, comment: 'Resumed!' }, 't1');
      check(approved, 'decision accepted after restart');
      let resumedState = '';
      for (let i = 0; i < 20; i++) {
        resumedState = apiB.getRunStatus('resume-run-1', 't1')?.state ?? '';
        if (resumedState === 'succeeded') break;
        await new Promise((r) => setTimeout(r, 20));
      }
      check(resumedState === 'succeeded', `resumed workflow completed after restart (got ${resumedState})`);
      apiB.shutdown();
    } finally {
      fs.rmSync(resumeDir, { recursive: true, force: true });
    }

    // RS256 OIDC JWKS verification
    const rsaPair = crypto.generateKeyPairSync('rsa', { modulusLength: 2048 });
    const pubJwk = rsaPair.publicKey.export({ format: 'jwk' });
    const jwks = new JWKSStore({ staticJson: JSON.stringify({ keys: [{ ...pubJwk, kid: 'rsa-1', alg: 'RS256' }] }) });
    const rsHdr = Buffer.from(JSON.stringify({ alg: 'RS256', kid: 'rsa-1', typ: 'JWT' })).toString('base64url');
    const rsPay = Buffer.from(JSON.stringify({ sub: 'sre', tenant_id: 't1', roles: ['sre_lead'], exp: Math.floor(Date.now() / 1000) + 600 })).toString('base64url');
    const signer = crypto.createSign('RSA-SHA256');
    signer.update(`${rsHdr}.${rsPay}`);
    const rsSig = signer.sign(rsaPair.privateKey).toString('base64url');
    const rsClaims = await verifyRS256JWT(`${rsHdr}.${rsPay}.${rsSig}`, jwks);
    check(rsClaims?.tenant_id === 't1' && rsClaims?.sub === 'sre', 'RS256 JWKS JWT verified');

    console.log('all durable-store & Ed25519 checks passed');
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
