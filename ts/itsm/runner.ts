// ts/itsm/runner.ts - standalone ITSM integration runner.
//
// Reads configuration from environment variables, builds the right connector,
// and polls the Go pipeline's /v1/groups endpoint, syncing each correlated
// group to the target ITSM (create/update on open, close on resolve).
//
// Run:  npm run start:itsm   (from the ts/ directory)
//
// Common env:
//   PIPELINE_URL          default http://localhost:8080
//   PIPELINE_API_KEY      optional, sent as X-API-Key + Bearer to the pipeline
//   TENANT_ID             default t1
//   POLL_INTERVAL_MS      default 15000
//   ITSM_TYPE             servicenow | jira | webhook   (default webhook)
//   MIN_ROOT_CAUSE_SCORE  default 0.4
//   ASSIGNMENT_GROUP      optional queue/group for new incidents
//
// ServiceNow: SERVICENOW_URL, SERVICENOW_USER, SERVICENOW_PASSWORD | SERVICENOW_TOKEN
// Jira:       JIRA_URL, JIRA_EMAIL, JIRA_API_TOKEN, JIRA_PROJECT_KEY,
//             JIRA_ISSUE_TYPE, JIRA_CHANGE_ISSUE_TYPE, JIRA_CLOSE_TRANSITION_ID
// Webhook:    ITSM_WEBHOOK_URL, ITSM_WEBHOOK_HEADERS (JSON), ITSM_LOOKUP_URL, ITSM_CHANGE_URL

import { ItsmConnector } from './connector';
import { ServiceNowConnector } from './servicenow';
import { JiraConnector } from './jira';
import { WebhookConnector } from './webhook';
import { ItsmBridge, PipelinePoller } from './bridge';

function env(name: string, fallback?: string): string {
  const v = process.env[name];
  if (v === undefined || v === '') {
    if (fallback !== undefined) return fallback;
    throw new Error(`missing required env var ${name}`);
  }
  return v;
}

function buildConnector(): ItsmConnector {
  const type = (process.env.ITSM_TYPE ?? 'webhook').toLowerCase();
  switch (type) {
    case 'servicenow':
      return new ServiceNowConnector({
        instanceUrl: env('SERVICENOW_URL'),
        username: process.env.SERVICENOW_USER,
        password: process.env.SERVICENOW_PASSWORD,
        token: process.env.SERVICENOW_TOKEN,
        defaultAssignmentGroup: process.env.ASSIGNMENT_GROUP,
      });
    case 'jira':
      return new JiraConnector({
        baseUrl: env('JIRA_URL'),
        email: env('JIRA_EMAIL'),
        apiToken: env('JIRA_API_TOKEN'),
        projectKey: env('JIRA_PROJECT_KEY'),
        issueType: process.env.JIRA_ISSUE_TYPE,
        changeIssueType: process.env.JIRA_CHANGE_ISSUE_TYPE,
        closeTransitionId: process.env.JIRA_CLOSE_TRANSITION_ID,
        searchPath: process.env.JIRA_SEARCH_PATH,
      });
    case 'webhook':
    default: {
      const headers = process.env.ITSM_WEBHOOK_HEADERS
        ? (JSON.parse(process.env.ITSM_WEBHOOK_HEADERS) as Record<string, string>)
        : undefined;
      return new WebhookConnector({
        url: env('ITSM_WEBHOOK_URL'),
        headers,
        lookupUrl: process.env.ITSM_LOOKUP_URL,
        changeUrl: process.env.ITSM_CHANGE_URL,
      });
    }
  }
}

function main(): void {
  const connector = buildConnector();
  const log = (level: 'info' | 'warn' | 'error', msg: string, meta?: unknown) =>
    console.log(`[${new Date().toISOString()}] ${level.toUpperCase()} ${msg}`, meta ?? '');

  const bridge = new ItsmBridge(connector, {
    assignmentGroup: process.env.ASSIGNMENT_GROUP,
    minRootCauseScore: process.env.MIN_ROOT_CAUSE_SCORE ? Number(process.env.MIN_ROOT_CAUSE_SCORE) : 0.4,
    log,
  });

  const poller = new PipelinePoller(bridge, {
    baseUrl: env('PIPELINE_URL', 'http://localhost:8080'),
    tenantId: env('TENANT_ID', 't1'),
    apiKey: process.env.PIPELINE_API_KEY,
    intervalMs: process.env.POLL_INTERVAL_MS ? Number(process.env.POLL_INTERVAL_MS) : 15_000,
    log,
  });

  log('info', `ITSM runner started (connector=${connector.name})`);
  poller.start();

  const shutdown = () => {
    log('info', 'shutting down');
    poller.stop();
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main();
