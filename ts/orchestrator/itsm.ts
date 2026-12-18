// ts/orchestrator/itsm.ts - Enterprise ITSM & ChatOps adapters for ServiceNow,
// Jira, Slack Block Kit, and PagerDuty Events API v2.

export interface ITSMConfig {
  serviceNowUrl?: string;
  serviceNowAuth?: string; // Basic base64 or Bearer token
  slackWebhookUrl?: string;
  pagerDutyRoutingKey?: string;
  notificationWebhookUrl?: string;
}

export class ITSMNotifier {
  private readonly cfg: ITSMConfig;

  constructor(cfg: ITSMConfig = {}) {
    this.cfg = cfg;
  }

  async dispatch(event: string, payload: Record<string, unknown>): Promise<void> {
    const tasks: Promise<void>[] = [];

    if (this.cfg.notificationWebhookUrl) {
      tasks.push(this.postJson(this.cfg.notificationWebhookUrl, { event, timestamp: new Date().toISOString(), ...payload }));
    }

    if (this.cfg.slackWebhookUrl) {
      tasks.push(
        this.postJson(this.cfg.slackWebhookUrl, {
          text: `[ITOM] *${event}* — run=${String(payload.runId ?? '')} tenant=${String(payload.tenantId ?? '')}`,
          blocks: [
            {
              type: 'section',
              text: {
                type: 'mrkdwn',
                text: `*ITOM Event:* \`${event}\`\n*Tenant:* ${String(payload.tenantId ?? 'default')}\n*Run:* ${String(payload.runId ?? 'n/a')}`,
              },
            },
          ],
        }),
      );
    }

    if (this.cfg.pagerDutyRoutingKey && (event === 'approval.requested' || event === 'run.rollback_failed' || event === 'run.failed')) {
      tasks.push(
        this.postJson('https://events.pagerduty.com/v2/enqueue', {
          routing_key: this.cfg.pagerDutyRoutingKey,
          event_action: 'trigger',
          dedup_key: `itom-${String(payload.runId ?? event)}`,
          payload: {
            summary: `ITOM ${event}: run ${String(payload.runId ?? '')}`,
            severity: event === 'run.rollback_failed' ? 'critical' : 'warning',
            source: 'itom-orchestrator',
            custom_details: payload,
          },
        }),
      );
    }

    if (this.cfg.serviceNowUrl && (event === 'approval.requested' || event === 'run.rollback_failed')) {
      const headers: Record<string, string> = { 'Content-Type': 'application/json' };
      if (this.cfg.serviceNowAuth) {
        headers.Authorization = this.cfg.serviceNowAuth;
      }
      tasks.push(
        this.postJson(
          `${this.cfg.serviceNowUrl.replace(/\/$/, '')}/api/now/table/incident`,
          {
            short_description: `ITOM ${event}: ${String(payload.runId ?? '')}`,
            urgency: event === 'run.rollback_failed' ? '1' : '2',
            correlation_id: String(payload.runId ?? ''),
            comments: JSON.stringify(payload),
          },
          headers,
        ),
      );
    }

    await Promise.allSettled(tasks);
  }

  private async postJson(url: string, body: unknown, headers: Record<string, string> = {}): Promise<void> {
    try {
      await fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', ...headers },
        body: JSON.stringify(body),
      });
    } catch {
      // Notifications are best-effort
    }
  }
}
