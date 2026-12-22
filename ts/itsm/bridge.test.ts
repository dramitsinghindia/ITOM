// ts/itsm/bridge.test.ts - tests for the ITSM bridge using a fake connector.

import {
  ItsmConnector,
  ItsmIncident,
  CreateIncidentInput,
  UpdateIncidentInput,
  ChangeRequest,
  CreateChangeRequestInput,
  CiRecord,
} from './connector';
import { ItsmBridge, CorrelatedGroup, derivePriority, buildDescription } from './bridge';

function check(cond: boolean, msg: string) { if (!cond) throw new Error('FAIL: ' + msg); }

class FakeConnector implements ItsmConnector {
  readonly name = 'fake';
  incidents = new Map<string, ItsmIncident>();
  created: CreateIncidentInput[] = [];
  updated: Array<{ id: string; patch: UpdateIncidentInput }> = [];
  closed: Array<{ id: string; resolution: string }> = [];
  private seq = 0;

  async createIncident(input: CreateIncidentInput): Promise<ItsmIncident> {
    this.created.push(input);
    const id = `inc-${++this.seq}`;
    const inc: ItsmIncident = {
      id, number: `INC${this.seq}`, state: 'new', priority: input.priority,
      shortDescription: input.shortDescription, correlationId: input.correlationId,
    };
    if (input.correlationId) this.incidents.set(input.correlationId, inc);
    return inc;
  }
  async updateIncident(id: string, patch: UpdateIncidentInput): Promise<ItsmIncident> {
    this.updated.push({ id, patch });
    return { id, number: id, state: 'updated', priority: patch.priority ?? 'P3', shortDescription: patch.shortDescription ?? '' };
  }
  async closeIncident(id: string, resolution: string): Promise<ItsmIncident> {
    this.closed.push({ id, resolution });
    return { id, number: id, state: 'closed', priority: 'P4', shortDescription: 'closed' };
  }
  async findIncidentByCorrelation(correlationId: string): Promise<ItsmIncident | null> {
    return this.incidents.get(correlationId) ?? null;
  }
  async getChangeRequest(_id: string): Promise<ChangeRequest | null> { return null; }
  async createChangeRequest(_i: CreateChangeRequestInput): Promise<ChangeRequest> {
    return { id: 'chg-1', number: 'CHG1', state: 'requested' };
  }
  async upsertCi(_ci: CiRecord): Promise<void> {}
}

function group(over: Partial<CorrelatedGroup> = {}): CorrelatedGroup {
  return {
    group_id: 'g1',
    tenant_id: 't1',
    opened_at: '2026-12-22T10:00:00Z',
    last_activity_at: '2026-12-22T10:05:00Z',
    root_cause: { ci_id: 'ci-db', score: 0.9, features: { coverage: 1 } },
    rca_candidates: [{ ci_id: 'ci-db', score: 0.9 }, { ci_id: 'ci-web', score: 0.3 }],
    alerts: {
      fp1: { severity: 'critical', ci_id: 'ci-db', check_name: 'Down' },
      fp2: { severity: 'major', ci_id: 'ci-web', check_name: 'HighLatency' },
    },
    alert_count: 2,
    raw_event_count: 120,
    ...over,
  };
}

async function main() {
  // Priority derivation
  check(derivePriority(group()) === 'P1', 'critical severity -> P1');
  check(derivePriority(group({ alerts: { a: { severity: 'minor' } }, root_cause: { ci_id: 'x', score: 0.2 } })) === 'P3', 'minor -> P3');
  check(derivePriority(group({ alerts: {}, root_cause: undefined })) === 'P4', 'empty -> P4');

  // Description includes root cause + candidates + counts
  const desc = buildDescription(group());
  check(desc.includes('ci-db') && desc.includes('120'), 'description has root cause + event count');

  // Create then idempotent update
  const c = new FakeConnector();
  const bridge = new ItsmBridge(c, { assignmentGroup: 'SRE' });
  let out = await bridge.processGroup(group());
  check(out.action === 'created' && c.created.length === 1, 'first call creates');
  check(c.created[0].correlationId === 'g1', 'correlation id passed');
  check(c.created[0].assignmentGroup === 'SRE', 'assignment group passed');

  out = await bridge.processGroup(group());
  check(out.action === 'updated' && c.created.length === 1 && c.updated.length === 1, 'second call updates, no duplicate');

  // Resolve
  out = await bridge.resolveGroup('g1');
  check(out.action === 'closed' && c.closed.length === 1, 'resolve closes incident');

  // Resolving again (or replaying a resolved group) is a no-op
  out = await bridge.resolveGroup('g1');
  check(out.action === 'skipped' && c.closed.length === 1, 'second resolve skipped');
  out = await bridge.processGroup(group({ status: 'resolved' }));
  check(out.action === 'skipped' && c.closed.length === 1, 'resolved group replay skipped');

  // Min score threshold skips low-score groups
  const c2 = new FakeConnector();
  const b2 = new ItsmBridge(c2, { minRootCauseScore: 0.95 });
  const out2 = await b2.processGroup(group());
  check(out2.action === 'skipped' && c2.created.length === 0, 'below threshold skipped');

  // Empty group skipped
  const out3 = await b2.processGroup(group({ alerts: {}, root_cause: undefined }));
  check(out3.action === 'skipped', 'empty group skipped');

  // Batch
  const c3 = new FakeConnector();
  const b3 = new ItsmBridge(c3);
  const outs = await b3.processGroups([group({ group_id: 'a' }), group({ group_id: 'b' })]);
  check(outs.length === 2 && c3.created.length === 2, 'batch processes all');

  console.log('all ITSM bridge checks passed');
}

main().catch((e) => { console.error(e.message); process.exit(1); });
