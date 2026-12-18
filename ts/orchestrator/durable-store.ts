// ts/orchestrator/durable-store.ts - Durable WAL + Snapshot persistence and
// SHA-256 hash-chained tamper-evident audit trail.

import * as crypto from 'crypto';
import * as fs from 'fs';
import * as path from 'path';
import { AuditEntry, Principal, Runbook } from './orchestrator';

export interface ChainedAuditEntry extends AuditEntry {
  prevHash: string;
  hash: string;
}

export interface PersistedSnapshot {
  runbooks: Runbook[];
  principals: Principal[];
  frozenCIs: string[];
  runHistory: Record<string, number[]>;
  runs: Array<{
    runId: string;
    tenantId: string;
    runbookId: string;
    targetCi: { id: string; environment: string };
    state: string;
    reason?: string;
    approvedBy?: string;
    completedSteps: string[];
    rolledBackSteps: string[];
  }>;
}

const GENESIS_HASH = '0'.repeat(64);

export function computeAuditHash(entry: AuditEntry, prevHash: string): string {
  const payload = JSON.stringify({
    prevHash,
    at: entry.at,
    tenantId: entry.tenantId,
    runId: entry.runId,
    actor: entry.actor,
    event: entry.event,
    detail: entry.detail ?? null,
  });
  return crypto.createHash('sha256').update(payload).digest('hex');
}

export function verifyAuditChain(entries: ChainedAuditEntry[]): {
  valid: boolean;
  checked: number;
  brokenAt?: number;
} {
  let prev = GENESIS_HASH;
  for (let i = 0; i < entries.length; i++) {
    const e = entries[i];
    if (e.prevHash !== prev) {
      return { valid: false, checked: i, brokenAt: i };
    }
    const expected = computeAuditHash(e, prev);
    if (e.hash !== expected) {
      return { valid: false, checked: i, brokenAt: i };
    }
    prev = e.hash;
  }
  return { valid: true, checked: entries.length };
}

export class DurableStore {
  private readonly dataDir?: string;
  private readonly auditPath?: string;
  private readonly snapshotPath?: string;
  public readonly auditLog: ChainedAuditEntry[] = [];
  private lastHash: string = GENESIS_HASH;

  constructor(dataDir?: string) {
    this.dataDir = dataDir;
    if (dataDir) {
      fs.mkdirSync(dataDir, { recursive: true });
      this.auditPath = path.join(dataDir, 'audit.jsonl');
      this.snapshotPath = path.join(dataDir, 'state.json');
      this.loadAuditFromDisk();
    }
  }

  private loadAuditFromDisk(): void {
    if (!this.auditPath || !fs.existsSync(this.auditPath)) return;
    const raw = fs.readFileSync(this.auditPath, 'utf8');
    for (const line of raw.split('\n')) {
      const trimmed = line.trim();
      if (!trimmed) continue;
      try {
        const entry = JSON.parse(trimmed) as ChainedAuditEntry;
        this.auditLog.push(entry);
        this.lastHash = entry.hash;
      } catch {
        // Ignore partial trailing line on crash recovery
      }
    }
  }

  appendAudit(entry: AuditEntry): ChainedAuditEntry {
    const chained: ChainedAuditEntry = {
      ...entry,
      prevHash: this.lastHash,
      hash: computeAuditHash(entry, this.lastHash),
    };
    this.lastHash = chained.hash;
    this.auditLog.push(chained);
    if (this.auditPath) {
      fs.appendFileSync(this.auditPath, JSON.stringify(chained) + '\n', 'utf8');
    }
    return chained;
  }

  verifyAudit(): { valid: boolean; checked: number; brokenAt?: number } {
    return verifyAuditChain(this.auditLog);
  }

  saveSnapshot(snap: PersistedSnapshot): void {
    if (!this.snapshotPath) return;
    const tmp = `${this.snapshotPath}.tmp`;
    fs.writeFileSync(tmp, JSON.stringify(snap, null, 2), 'utf8');
    fs.renameSync(tmp, this.snapshotPath);
  }

  loadSnapshot(): PersistedSnapshot | null {
    if (!this.snapshotPath || !fs.existsSync(this.snapshotPath)) return null;
    try {
      const raw = fs.readFileSync(this.snapshotPath, 'utf8');
      return JSON.parse(raw) as PersistedSnapshot;
    } catch {
      return null;
    }
  }
}
