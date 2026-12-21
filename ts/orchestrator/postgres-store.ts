// ts/orchestrator/postgres-store.ts - Pure Node.js PostgreSQL v3 wire client
// for durable runbooks, runs, principals, change freezes, and chained audit.

import * as crypto from 'crypto';
import * as fs from 'fs';
import * as net from 'net';
import * as tls from 'tls';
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
  private readonly sslMode: string;
  private readonly sslRootCert?: string;

  constructor(dsn: string) {
    const u = new URL(dsn);
    this.host = u.hostname || 'localhost';
    this.port = Number(u.port || 5432);
    this.user = decodeURIComponent(u.username || 'itom');
    this.password = decodeURIComponent(u.password || '');
    this.database = u.pathname.replace(/^\//, '') || 'itom';
    this.sslMode = (u.searchParams.get('sslmode') || 'prefer').toLowerCase();
    this.sslRootCert = u.searchParams.get('sslrootcert') || undefined;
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
      CREATE TABLE IF NOT EXISTS distributed_leases (
        lease_key TEXT PRIMARY KEY,
        owner_id TEXT NOT NULL,
        expires_at TIMESTAMPTZ NOT NULL
      );
    `);
  }

  /** Acquires an exclusive cross-replica lease (PostgreSQL row lock with TTL). */
  async tryAcquireLease(leaseKey: string, ownerId: string, ttlMs = 30_000): Promise<boolean> {
    const rows = await this.query(
      `INSERT INTO distributed_leases (lease_key, owner_id, expires_at)
       VALUES (${hexText(leaseKey)}, ${hexText(ownerId)}, NOW() + (${Math.max(1000, Math.trunc(ttlMs))} || ' milliseconds')::interval)
       ON CONFLICT (lease_key) DO UPDATE
         SET owner_id = EXCLUDED.owner_id, expires_at = EXCLUDED.expires_at
         WHERE distributed_leases.expires_at < NOW() OR distributed_leases.owner_id = EXCLUDED.owner_id
       RETURNING owner_id;`,
    );
    return rows.length === 1 && rows[0][0] === ownerId;
  }

  async releaseLease(leaseKey: string, ownerId: string): Promise<void> {
    await this.query(
      `DELETE FROM distributed_leases WHERE lease_key = ${hexText(leaseKey)} AND owner_id = ${hexText(ownerId)};`,
    );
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

  query(sql: string, tenantId?: string): Promise<string[][]> {
    return new Promise((resolve, reject) => {
      const tcp = net.createConnection({ host: this.host, port: this.port });
      let stream: net.Socket | tls.TLSSocket = tcp;
      let buf = Buffer.alloc(0);
      let ready = false;
      let tlsHandshakeDone = this.sslMode === 'disable';
      const rows: string[][] = [];
      let queryErr: string | null = null;
      let done = false;
      let scramState: { clientNonce: string; clientFirstBar: string; serverSig?: Buffer } | null = null;

      const fail = (err: Error) => {
        if (done) return;
        done = true;
        try {
          stream.destroy();
        } catch {
          // ignore
        }
        reject(err);
      };

      const sendStartup = (s: net.Socket | tls.TLSSocket) => {
        const userPart = Buffer.from(`user\0${this.user}\0database\0${this.database}\0\0`, 'utf8');
        const pkt = Buffer.alloc(8 + userPart.length);
        pkt.writeUInt32BE(pkt.length, 0);
        pkt.writeUInt32BE(196608, 4);
        userPart.copy(pkt, 8);
        s.write(pkt);
      };

      const handleData = (chunk: Buffer) => {
        if (!tlsHandshakeDone) {
          tlsHandshakeDone = true;
          const b = chunk[0];
          if (b === 'N'.charCodeAt(0)) {
            if (this.sslMode === 'require' || this.sslMode === 'verify-ca' || this.sslMode === 'verify-full') {
              fail(new Error(`postgres server rejected SSL (sslmode=${this.sslMode})`));
              return;
            }
            sendStartup(tcp);
            if (chunk.length > 1) {
              buf = Buffer.concat([buf, chunk.subarray(1)]);
            }
            return;
          }
          if (b !== 'S'.charCodeAt(0)) {
            fail(new Error(`unexpected SSL negotiation response ${b}`));
            return;
          }
          const tlsOpts: tls.ConnectionOptions = {
            socket: tcp,
            servername: this.host,
            rejectUnauthorized: this.sslMode === 'verify-full' || this.sslMode === 'verify-ca',
          };
          if (this.sslRootCert) {
            tlsOpts.ca = fs.readFileSync(this.sslRootCert);
          }
          const tlsSock = tls.connect(tlsOpts, () => {
            stream = tlsSock;
            tlsSock.on('data', handleData);
            tlsSock.on('error', fail);
            sendStartup(tlsSock);
          });
          tlsSock.on('error', fail);
          return;
        }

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
                writePassword(stream, this.password);
              } else if (code === 5) {
                const salt = payload.subarray(4, 8);
                writePassword(stream, pgMd5(this.user, this.password, salt));
              } else if (code === 10) {
                const mechs = payload.subarray(4).toString('utf8');
                if (!mechs.includes('SCRAM-SHA-256')) {
                  fail(new Error(`unsupported SASL mechanism: ${mechs}`));
                  return;
                }
                const nonce = crypto.randomBytes(18).toString('base64');
                const escUser = this.user.replace(/=/g, '=3D').replace(/,/g, '=2C');
                const clientFirstBar = `n=${escUser},r=${nonce}`;
                scramState = { clientNonce: nonce, clientFirstBar };
                writeSASLInitial(stream, 'SCRAM-SHA-256', `n,,${clientFirstBar}`);
              } else if (code === 11 && scramState) {
                const serverFirst = payload.subarray(4).toString('utf8');
                try {
                  const { finalMsg, serverSig } = computeScramClientFinal(
                    this.password,
                    scramState.clientNonce,
                    scramState.clientFirstBar,
                    serverFirst,
                  );
                  scramState.serverSig = serverSig;
                  writePassword(stream, finalMsg);
                } catch (e) {
                  fail(e as Error);
                  return;
                }
              } else if (code === 12 && scramState) {
                const serverFinal = payload.subarray(4).toString('utf8');
                if (!serverFinal.startsWith('v=')) {
                  fail(new Error('invalid scram server final'));
                  return;
                }
                const got = Buffer.from(serverFinal.slice(2), 'base64');
                if (!scramState.serverSig || got.length !== scramState.serverSig.length || !crypto.timingSafeEqual(got, scramState.serverSig)) {
                  fail(new Error('scram server signature mismatch'));
                  return;
                }
              } else if (code !== 0) {
                fail(new Error(`unsupported postgres auth method ${code}`));
                return;
              }
            } else if (msgType === 'E') {
              fail(new Error(parsePgErr(payload)));
              return;
            } else if (msgType === 'Z') {
              ready = true;
              const effectiveSql = tenantId
                ? `SELECT set_config('app.tenant_id', ${hexText(tenantId)}, false); ${sql}`
                : sql;
              const sqlBuf = Buffer.from(effectiveSql + '\0', 'utf8');
              const qPkt = Buffer.alloc(5 + sqlBuf.length);
              qPkt[0] = 'Q'.charCodeAt(0);
              qPkt.writeUInt32BE(4 + sqlBuf.length, 1);
              sqlBuf.copy(qPkt, 5);
              stream.write(qPkt);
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
              stream.end();
              if (queryErr) reject(new Error(queryErr));
              else resolve(rows);
              return;
            }
          }
        }
      };

      tcp.setTimeout(10_000, () => fail(new Error('postgres timeout')));
      tcp.on('error', fail);
      tcp.on('data', handleData);
      tcp.on('connect', () => {
        if (this.sslMode === 'disable') {
          sendStartup(tcp);
          return;
        }
        const sslReq = Buffer.alloc(8);
        sslReq.writeUInt32BE(8, 0);
        sslReq.writeUInt32BE(80877103, 4);
        tcp.write(sslReq);
      });
    });
  }
}

function writeSASLInitial(sock: net.Socket | tls.TLSSocket, mech: string, initial: string) {
  const mechBuf = Buffer.from(mech + '\0', 'utf8');
  const initBuf = Buffer.from(initial, 'utf8');
  const total = 4 + mechBuf.length + 4 + initBuf.length;
  const pkt = Buffer.alloc(1 + total);
  pkt[0] = 'p'.charCodeAt(0);
  pkt.writeUInt32BE(total, 1);
  let pos = 5;
  mechBuf.copy(pkt, pos);
  pos += mechBuf.length;
  pkt.writeUInt32BE(initBuf.length, pos);
  pos += 4;
  initBuf.copy(pkt, pos);
  sock.write(pkt);
}

function computeScramClientFinal(
  password: string,
  clientNonce: string,
  clientFirstBar: string,
  serverFirst: string,
): { finalMsg: string; serverSig: Buffer } {
  const kv: Record<string, string> = {};
  for (const part of serverFirst.split(',')) {
    const idx = part.indexOf('=');
    if (idx > 0) kv[part.slice(0, idx)] = part.slice(idx + 1);
  }
  const nonce = kv.r ?? '';
  if (!nonce.startsWith(clientNonce)) throw new Error('scram nonce mismatch');
  const salt = Buffer.from(kv.s ?? '', 'base64');
  const iter = Number(kv.i ?? '0');
  if (!Number.isFinite(iter) || iter < 1) throw new Error('scram invalid iteration count');

  const salted = crypto.pbkdf2Sync(password, salt, iter, 32, 'sha256');
  const clientKey = crypto.createHmac('sha256', salted).update('Client Key').digest();
  const storedKey = crypto.createHash('sha256').update(clientKey).digest();
  const serverKey = crypto.createHmac('sha256', salted).update('Server Key').digest();

  const withoutProof = `c=biws,r=${nonce}`;
  const authMsg = `${clientFirstBar},${serverFirst},${withoutProof}`;
  const clientSig = crypto.createHmac('sha256', storedKey).update(authMsg).digest();
  const proof = Buffer.alloc(clientKey.length);
  for (let i = 0; i < clientKey.length; i++) {
    proof[i] = clientKey[i] ^ clientSig[i];
  }
  const serverSig = crypto.createHmac('sha256', serverKey).update(authMsg).digest();
  return { finalMsg: `${withoutProof},p=${proof.toString('base64')}`, serverSig };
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
