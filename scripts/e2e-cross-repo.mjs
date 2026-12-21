#!/usr/bin/env node
// Cross-repo ITOM <-> ITSM End-to-End Integration Test
// Usage:
//   Mock smoke (no running stack needed):
//     node scripts/e2e-cross-repo.mjs --mock-smoke
//   Live stack:
//     ITOM_PIPELINE_URL=http://localhost:8080 \
//     ITOM_ORCHESTRATOR_URL=http://localhost:8081 \
//     ITSM_URL=http://localhost:4000 \
//     ITSM_TOKEN=<jwt> \
//     node scripts/e2e-cross-repo.mjs

import assert from 'node:assert/strict';
import http from 'node:http';
import crypto from 'node:crypto';

const isMock = process.argv.includes('--mock-smoke');
const traceparent = `00-${crypto.randomBytes(16).toString('hex')}-${crypto.randomBytes(8).toString('hex')}-01`;
const tenantId = process.env.ITOM_TENANT_ID || 't1';

async function jsonReq(url, { method = 'GET', headers = {}, body } = {}) {
  const res = await fetch(url, {
    method,
    headers: {
      'Content-Type': 'application/json',
      'X-Tenant-ID': tenantId,
      traceparent,
      ...headers,
    },
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  const text = await res.text();
  const data = text ? JSON.parse(text) : null;
  return { status: res.status, data, headers: res.headers };
}

function startMockStack() {
  const state = {
    groups: new Map(),
    maintenance: new Map(),
    freezes: new Map(),
    tickets: new Map(),
    seenHeaders: [],
  };

  const readJson = (req) =>
    new Promise((resolve) => {
      const chunks = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => {
        const raw = Buffer.concat(chunks).toString('utf8');
        resolve(raw ? JSON.parse(raw) : {});
      });
    });

  const server = http.createServer(async (req, res) => {
    const url = req.url || '/';
    state.seenHeaders.push({
      method: req.method,
      url,
      traceparent: req.headers.traceparent,
      idempotencyKey: req.headers['idempotency-key'],
    });
    const send = (code, obj) => {
      res.writeHead(code, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(obj));
    };

    if (req.method === 'GET' && url === '/v1/ready') return send(200, { status: 'ok' });
    if (req.method === 'POST' && url === '/v1/events') {
      const events = await readJson(req);
      const gid = 'grp-e2e-1';
      state.groups.set(gid, { group_id: gid, status: 'open', root_cause: { ci_id: 'db-orders', score: 0.92 }, count: events.length });
      return send(202, { accepted: events.length, group_id: gid });
    }
    if (req.method === 'GET' && url === '/v1/groups') {
      return send(200, Array.from(state.groups.values()));
    }
    if (req.method === 'POST' && url === '/v1/maintenance') {
      const b = await readJson(req);
      state.maintenance.set(b.window_id, b);
      return send(201, b);
    }
    if (req.method === 'DELETE' && url.startsWith('/v1/maintenance/')) {
      const id = decodeURIComponent(url.replace('/v1/maintenance/', ''));
      state.maintenance.delete(id);
      return send(200, { deleted: id });
    }
    if (req.method === 'POST' && url === '/v1/change-freezes') {
      const b = await readJson(req);
      state.freezes.set(b.ci_id, b.frozen);
      return send(200, b);
    }
    if (req.method === 'POST' && url === '/api/tickets') {
      const b = await readJson(req);
      const ticket = { id: 'tick-e2e-1', number: 'INC-000777', status: 'new', version: 1, ...b };
      state.tickets.set(ticket.id, ticket);
      return send(201, ticket);
    }
    if (req.method === 'POST' && url.match(/^\/api\/tickets\/[^/]+\/transition$/)) {
      const id = url.split('/')[3];
      const b = await readJson(req);
      const t = state.tickets.get(id);
      if (!t) return send(404, { error: 'not found' });
      t.status = b.to;
      t.version += 1;
      return send(200, t);
    }
    return send(404, { error: `unhandled ${req.method} ${url}` });
  });

  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      const base = `http://127.0.0.1:${port}`;
      resolve({ server, state, pipelineUrl: base, orchestratorUrl: base, itsmUrl: base });
    });
  });
}

async function main() {
  let mock = null;
  let pipelineUrl = (process.env.ITOM_PIPELINE_URL || '').replace(/\/$/, '');
  let orchestratorUrl = (process.env.ITOM_ORCHESTRATOR_URL || '').replace(/\/$/, '');
  let itsmUrl = (process.env.ITSM_URL || '').replace(/\/$/, '');
  const itsmToken = process.env.ITSM_TOKEN || 'e2e-token';

  if (isMock || !pipelineUrl || !orchestratorUrl || !itsmUrl) {
    mock = await startMockStack();
    pipelineUrl = mock.pipelineUrl;
    orchestratorUrl = mock.orchestratorUrl;
    itsmUrl = mock.itsmUrl;
  }

  try {
    // 1. Verify ITOM readiness
    const ready = await jsonReq(`${pipelineUrl}/v1/ready`);
    assert.equal(ready.status, 200, 'pipeline /v1/ready should return 200');

    // 2. Ingest alert storm into ITOM pipeline
    const ingest = await jsonReq(`${pipelineUrl}/v1/events`, {
      method: 'POST',
      headers: { 'Idempotency-Key': 'e2e-storm-1' },
      body: [
        { source_system: 'prometheus', node: 'app-cart', check_name: 'HighLatency', event_class: 'latency', severity: 'major', summary: 'Cart latency elevated' },
        { source_system: 'zabbix', node: 'db-orders', check_name: 'Down', event_class: 'availability', severity: 'critical', summary: 'Orders DB unreachable' },
      ],
    });
    assert.equal(ingest.status, 202, 'event ingest should return 202');

    // 3. Create correlated incident in ITSM (simulating ITSMBridge)
    const authHdr = { Authorization: `Bearer ${itsmToken}` };
    const ticket = await jsonReq(`${itsmUrl}/api/tickets`, {
      method: 'POST',
      headers: { ...authHdr, 'Idempotency-Key': 'itom-group-grp-e2e-1-open' },
      body: {
        type: 'incident',
        title: '[ITOM] Correlated Incident on db-orders (Group grp-e2e-1)',
        description: 'Automated E2E correlation check',
        impact: 1,
        urgency: 1,
        category: 'monitoring',
        channel: 'monitoring',
      },
    });
    assert.ok(ticket.status >= 200 && ticket.status < 300, 'ITSM ticket creation failed');
    const ticketId = ticket.data.id;

    // 4. Simulate ITSM Change -> ITOM maintenance window + high-risk change freeze
    const maint = await jsonReq(`${pipelineUrl}/v1/maintenance`, {
      method: 'POST',
      headers: { 'Idempotency-Key': 'itsm-outbox-chg-open' },
      body: {
        window_id: 'chg-e2e-1',
        ci_id: 'db-orders',
        reason: 'CHG-E2E: Planned failover',
        starts_at: new Date().toISOString(),
        ends_at: new Date(Date.now() + 3600_000).toISOString(),
      },
    });
    assert.ok(maint.status >= 200 && maint.status < 300, 'maintenance creation failed');

    const freezeOn = await jsonReq(`${orchestratorUrl}/v1/change-freezes`, {
      method: 'POST',
      headers: { 'Idempotency-Key': 'itsm-outbox-chg-freeze' },
      body: { ci_id: 'db-orders', frozen: true },
    });
    assert.equal(freezeOn.status, 200, 'change freeze enable failed');

    // 5. Simulate Change completion -> lift maintenance + freeze
    const maintDel = await jsonReq(`${pipelineUrl}/v1/maintenance/chg-e2e-1`, {
      method: 'DELETE',
      headers: { 'Idempotency-Key': 'itsm-outbox-chg-close' },
    });
    assert.equal(maintDel.status, 200, 'maintenance delete failed');

    const freezeOff = await jsonReq(`${orchestratorUrl}/v1/change-freezes`, {
      method: 'POST',
      headers: { 'Idempotency-Key': 'itsm-outbox-chg-unfreeze' },
      body: { ci_id: 'db-orders', frozen: false },
    });
    assert.equal(freezeOff.status, 200, 'change freeze disable failed');

    // 6. Auto-resolve ITSM incident when ITOM group clears
    const resolved = await jsonReq(`${itsmUrl}/api/tickets/${ticketId}/transition`, {
      method: 'POST',
      headers: { ...authHdr, 'Idempotency-Key': 'itom-group-grp-e2e-1-resolve' },
      body: { to: 'resolved', version: ticket.data.version || 1, note: 'Auto-resolved by E2E test' },
    });
    assert.equal(resolved.status, 200, 'ITSM incident resolution failed');

    if (mock) {
      assert.equal(mock.state.maintenance.size, 0, 'maintenance window should be removed');
      assert.equal(mock.state.freezes.get('db-orders'), false, 'freeze should be lifted');
      assert.equal(mock.state.tickets.get(ticketId).status, 'resolved', 'ticket should be resolved');
      assert.ok(
        mock.state.seenHeaders.every((h) => h.traceparent === traceparent),
        'every cross-repo request should propagate traceparent',
      );
      assert.ok(
        mock.state.seenHeaders.some((h) => h.idempotencyKey === 'itom-group-grp-e2e-1-open'),
        'expected Idempotency-Key on ITSM ticket create',
      );
    }

    console.log(`Cross-repo ITOM<->ITSM E2E test PASSED (${mock ? 'mock-smoke' : 'live'})`);
  } finally {
    if (mock) {
      mock.server.close();
    }
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
