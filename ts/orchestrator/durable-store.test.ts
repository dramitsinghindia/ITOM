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

    console.log('all durable-store & Ed25519 checks passed');
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
