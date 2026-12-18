// ts/orchestrator/postgres-store.ts - Pure Node.js PostgreSQL v3 wire client
// for durable runbooks, runs, principals, change freezes, and chained audit.

import * as crypto from 'crypto';
import * as net from 'net';
import { URL } from 'url';
import { Principal, Runbook } from './orchestrator';
import { ChainedAuditEntry, PersistedSnapshot } from './durable-store';

function hexText(s: string): string {
  return `convert_from(decode('${Buffer.from(s, 'utf8').toString('hex')}','hex'),'UTF8')`;
}

function hexJsonb(v: unknown): string {
  return `${hexText(JSON.stringify(v))}::jsonb`;
}

export class PostgresOrchestratorStore {
  private readonly host: string;
  private readonly port: number;
  private readonly user: string;
  private readonly password: string;
  private readonly database: string;

  constructor(dsn: string) {
    const u = new URL(dsn);
    this.host = u.hostname || 'localhost';
    this.port = Number(u.port || 5432);
    this.user = decodeURIComponent(u.username || 'itom');
    this.password = decodeURIComponent(u.password || '');
    this.database = u.pathname.replace(/^\//, '') || 'itom';
  }

  async migrate(): Promise<void> {
    await this.query(`
      CREATE TABLE IF NOT EXISTS runbooks (
        runbook_id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        version INTEGER NOT NULL,
        risk TEXT NOT NULL,
        enabled BOOLEAN NOT NULL DEFAULT TRUE,
        signature TEXT NOT NULL,
        definition JSONB NOT NULL,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
      CREATE TABLE IF NOT EXISTS runbook_runs (
        run_id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        runbook_id TEXT NOT NULL,
        target_ci TEXT NOT NULL,
        environment TEXT NOT NULL,
        state TEXT NOT NULL,
        approved_by TEXT,
        reason TEXT,
        completed_steps JSONB NOT NULL DEFAULT '[]'::jsonb,
        rolled_back_steps JSONB NOT NULL DEFAULT '[]'::jsonb,
        request_meta JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
      CREATE TABLE IF NOT EXISTS orchestrator_state (
        key TEXT PRIMARY KEY,
        value JSONB NOT NULL,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
      CREATE TABLE IF NOT EXISTS audit_log (
        seq BIGSERIAL PRIMARY KEY,
        at_ms BIGINT NOT NULL,
        tenant_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        actor TEXT NOT NULL,
        event TEXT NOT NULL,
        detail JSONB,
        prev_hash TEXT NOT NULL,
        entry_hash TEXT NOT NULL
      );
    `);
  }

  async appendAudit(entry: ChainedAuditEntry): Promise<void> {
    const detailExpr = entry.detail !== undefined ? hexJsonb(entry.detail) : 'NULL';
    await this.query(
      `INSERT INTO audit_log (at_ms, tenant_id, run_id, actor, event, detail, prev_hash, entry_hash)
       VALUES (${Math.trunc(entry.at)}, ${hexText(entry.tenantId)}, ${hexText(entry.runId)}, ${hexText(entry.actor)}, ${hexText(entry.event)}, ${detailExpr}, ${hexText(entry.prevHash)}, ${hexText(entry.hash)});`,
    );
  }

  async loadAudit(): Promise<ChainedAuditEntry[]> {
    const rows = await this.query(
      `SELECT at_ms, tenant_id, run_id, actor, event, COALESCE(detail::text,''), prev_hash, entry_hash
       FROM audit_log ORDER BY seq ASC;`,
    );
    return rows.map((r) => ({
      at: Number(r[0]),
      tenantId: r[1],
      runId: r[2],
      actor: r[3],
      event: r[4],
      detail: r[5] ? (JSON.parse(r[5]) as Record<string, unknown>) : undefined,
      prevHash: r[6],
      hash: r[7],
    }));
  }

  async saveSnapshot(snap: PersistedSnapshot): Promise<void> {
    await this.query(
      `INSERT INTO orchestrator_state (key, value) VALUES ('snapshot', ${hexJsonb(snap)})
       ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW();`,
    );
  }

  async loadSnapshot(): Promise<PersistedSnapshot | null> {
    const rows = await this.query(`SELECT value::text FROM orchestrator_state WHERE key = 'snapshot' LIMIT 1;`);
    if (rows.length === 0) return null;
    return JSON.parse(rows[0][0]) as PersistedSnapshot;
  }

  async saveRunbook(rb: Runbook): Promise<void> {
    await this.query(
      `INSERT INTO runbooks (runbook_id, name, version, risk, enabled, signature, definition)
       VALUES (${hexText(rb.id)}, ${hexText(rb.name)}, ${Math.trunc(rb.version)}, ${hexText(rb.risk)}, ${Boolean(rb.enabled)}, ${hexText(rb.signature)}, ${hexJsonb(rb)})
       ON CONFLICT (runbook_id) DO UPDATE SET
         name=EXCLUDED.name, version=EXCLUDED.version, risk=EXCLUDED.risk,
         enabled=EXCLUDED.enabled, signature=EXCLUDED.signature, definition=EXCLUDED.definition, updated_at=NOW();`,
    );
  }

  async savePrincipals(principals: Principal[]): Promise<void> {
    await this.query(
      `INSERT INTO orchestrator_state (key, value) VALUES ('principals', ${hexJsonb(principals)})
       ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW();`,
    );
  }

  query(sql: string): Promise<string[][]> {
    return new Promise((resolve, reject) => {
      const sock = net.createConnection({ host: this.host, port: this.port });
      let buf = Buffer.alloc(0);
      let ready = false;
      const rows: string[][] = [];
      let queryErr: string | null = null;
      let done = false;

      const fail = (err: Error) => {
        if (done) return;
        done = true;
        sock.destroy();
        reject(err);
      };

      sock.setTimeout(10_000, () => fail(new Error('postgres timeout')));
      sock.on('error', fail);

      sock.on('connect', () => {
        const userPart = Buffer.from(`user\0${this.user}\0database\0${this.database}\0\0`, 'utf8');
        const pkt = Buffer.alloc(8 + userPart.length);
        pkt.writeUInt32BE(pkt.length, 0);
        pkt.writeUInt32BE(196608, 4);
        userPart.copy(pkt, 8);
        sock.write(pkt);
      });

      sock.on('data', (chunk: Buffer) => {
        buf = Buffer.concat([buf, chunk]);
        while (buf.length >= 5) {
          const msgType = String.fromCharCode(buf[0]);
          const msgLen = buf.readUInt32BE(1) - 4;
          if (buf.length < 5 + msgLen) break;
          const payload = buf.subarray(5, 5 + msgLen);
          buf = buf.subarray(5 + msgLen);

          if (!ready) {
            if (msgType === 'R') {
              const code = payload.readUInt32BE(0);
              if (code === 3) {
                writePassword(sock, this.password);
              } else if (code === 5) {
                const salt = payload.subarray(4, 8);
                writePassword(sock, pgMd5(this.user, this.password, salt));
              } else if (code !== 0) {
                fail(new Error(`unsupported postgres auth method ${code}`));
                return;
              }
            } else if (msgType === 'E') {
              fail(new Error(parsePgErr(payload)));
              return;
            } else if (msgType === 'Z') {
              ready = true;
              const sqlBuf = Buffer.from(sql + '\0', 'utf8');
              const qPkt = Buffer.alloc(5 + sqlBuf.length);
              qPkt[0] = 'Q'.charCodeAt(0);
              qPkt.writeUInt32BE(4 + sqlBuf.length, 1);
              sqlBuf.copy(qPkt, 5);
              sock.write(qPkt);
            }
          } else {
            if (msgType === 'D') {
              const cols = payload.readUInt16BE(0);
              let pos = 2;
              const row: string[] = [];
              for (let i = 0; i < cols; i++) {
                const len = payload.readInt32BE(pos);
                pos += 4;
                if (len < 0) {
                  row.push('');
                } else {
                  row.push(payload.subarray(pos, pos + len).toString('utf8'));
                  pos += len;
                }
              }
              rows.push(row);
            } else if (msgType === 'E') {
              queryErr = parsePgErr(payload);
            } else if (msgType === 'Z') {
              done = true;
              sock.end();
              if (queryErr) reject(new Error(queryErr));
              else resolve(rows);
              return;
            }
          }
        }
      });
    });
  }
}

function writePassword(sock: net.Socket, pw: string) {
  const b = Buffer.from(pw + '\0', 'utf8');
  const pkt = Buffer.alloc(5 + b.length);
  pkt[0] = 'p'.charCodeAt(0);
  pkt.writeUInt32BE(4 + b.length, 1);
  b.copy(pkt, 5);
  sock.write(pkt);
}

function pgMd5(user: string, pass: string, salt: Buffer): string {
  const inner = crypto.createHash('md5').update(pass + user).digest('hex');
  const outer = crypto.createHash('md5').update(Buffer.concat([Buffer.from(inner), salt])).digest('hex');
  return 'md5' + outer;
}

function parsePgErr(payload: Buffer): string {
  const parts: string[] = [];
  let i = 0;
  while (i < payload.length) {
    const code = String.fromCharCode(payload[i++]);
    if (code === '\0') break;
    let end = i;
    while (end < payload.length && payload[end] !== 0) end++;
    if (code === 'M' || code === 'S') {
      parts.push(payload.subarray(i, end).toString('utf8'));
    }
    i = end + 1;
  }
  return parts.join(': ') || 'postgres error';
}
