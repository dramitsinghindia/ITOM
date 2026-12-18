// ts/glue/pipeline-orchestrator-glue.test.ts - tests for the glue layer.

import { Runbook } from '../orchestrator/orchestrator';
import { InMemoryRuntime } from '../orchestrator/runtime';
import { PipelineOrchestratorGlue, CorrelatedGroup } from './pipeline-orchestrator-glue';

function check(cond: boolean, msg: string) { if (!cond) throw new Error('FAIL: ' + msg); }

async function main() {
  const rt = new InMemoryRuntime();

  const rb: Runbook = {
    id: 'rb-db-restart',
    name: 'restart-db',
    version: 1,
    risk: 'medium',
    enabled: true,
    signature: 'sig',
    parameters: [{ name: 'namespace', type: 'k8s_name' }],
    approval: {
      requiredForRisk: ['high', 'critical'],
      requiredForEnvironments: [],
      approverRoles: ['sre_lead'],
      timeoutMs: 900_000,
    },
    maxRunsPerCiPerHour: 10,
    steps: [
      { id: 'restart', action: 'k8s.rollout_restart', args: { ns: '{{namespace}}' }, timeoutMs: 300_000 },
    ],
  };

  const glue = new PipelineOrchestratorGlue(rt);
  glue.registerRunbook(rb);
  glue.registerCi('ci-db', { ciClass: 'database', environment: 'prod', defaultParams: { namespace: 'orders' } });
  glue.registerCi('ci-web', { ciClass: 'service', environment: 'staging' });
  glue.addMapping({ ciClass: 'database', runbookId: 'rb-db-restart', environment: 'prod', minScore: 0.7, autoApprove: true });

  const group: CorrelatedGroup = {
    group_id: 'g1',
    tenant_id: 't1',
    status: 'open',
    opened_at: new Date().toISOString(),
    last_activity_at: new Date().toISOString(),
    root_cause: { ci_id: 'ci-db', score: 0.85, features: {} },
    alerts: {},
  };

  const runIds = await glue.processGroup(group);
  check(runIds.length === 1, 'one run submitted');
  const result = glue.getRun(runIds[0]);
  check(result !== undefined, 'run result recorded');
  check(result!.state === 'succeeded', 'run succeeded');
  check(rt.calls[0].call.args.ns === 'orders', 'defaultParams propagated');

  // Re-processing the same group must be idempotent
  const repeat = await glue.processGroup(group);
  check(repeat.length === 0, 'duplicate group publication is idempotent');

  // Score below minScore -> skipped
  const lowScore = await glue.processGroup({
    ...group,
    group_id: 'g-low',
    root_cause: { ci_id: 'ci-db', score: 0.4, features: {} },
  });
  check(lowScore.length === 0, 'low RCA score skipped');

  // CI class mismatch -> skipped
  const wrongClass = await glue.processGroup({
    ...group,
    group_id: 'g-web',
    root_cause: { ci_id: 'ci-web', score: 0.9, features: {} },
  });
  check(wrongClass.length === 0, 'ciClass mismatch skipped');

  // Group without root cause -> no runs
  const empty = await glue.processGroup({
    group_id: 'g2',
    tenant_id: 't1',
    opened_at: new Date().toISOString(),
    last_activity_at: new Date().toISOString(),
    alerts: {},
  });
  check(empty.length === 0, 'no root cause = no runs');

  console.log('all glue checks passed');
}

main().catch((e) => { console.error(e.message); process.exit(1); });
