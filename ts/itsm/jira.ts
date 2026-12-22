// ts/itsm/jira.ts - Jira Service Management adapter using the Jira Cloud REST API.
//
// Issues:  POST /rest/api/3/issue
// Search:  GET  /rest/api/3/search/jql?jql=...  (override searchPath for older Server/DC)
// Changes: JSM change issue type (configured per project)
//
// Auth: Basic (email + API token). See
// https://support.atlassian.com/atlassian-account/docs/manage-api-tokens-for-your-atlassian-account/
//
// Notes:
// - Jira Cloud v3 descriptions use Atlassian Document Format (ADF); we build a
//   minimal ADF doc from plain text.
// - Jira Cloud removed the legacy `/rest/api/3/search`; lookups use
//   `/rest/api/3/search/jql` by default.
// - Jira has no native CMDB; upsertCi is a no-op unless you use Jira Assets,
//   in which case extend this adapter.

import {
  ItsmConnector,
  ItsmIncident,
  CreateIncidentInput,
  UpdateIncidentInput,
  IncidentPriority,
  ChangeRequest,
  CreateChangeRequestInput,
  CiRecord,
  basicAuthHeader,
  requestJson,
  ItsmNotSupportedError,
} from './connector';

export interface JiraConfig {
  /** e.g. https://your-domain.atlassian.net */
  baseUrl: string;
  email: string;
  apiToken: string;
  projectKey: string;
  issueType?: string;        // default 'Incident'
  changeIssueType?: string;  // default 'Change'
  /** Optional transition id used to close incidents (JSM workflow). */
  closeTransitionId?: string;
  /**
   * Search endpoint path. Jira Cloud removed `/rest/api/3/search` in favour of
   * `/rest/api/3/search/jql`; override this for older Jira Server/DC versions.
   */
  searchPath?: string;
}

const JIRA_PRIORITY: Record<IncidentPriority, string> = {
  P1: 'Highest',
  P2: 'High',
  P3: 'Medium',
  P4: 'Low',
};

function adf(text: string): Record<string, unknown> {
  return {
    type: 'doc',
    version: 1,
    content: [
      {
        type: 'paragraph',
        content: [{ type: 'text', text: text || ' ' }],
      },
    ],
  };
}

export class JiraConnector implements ItsmConnector {
  readonly name = 'jira';
  private readonly base: string;
  private readonly headers: Record<string, string>;

  constructor(private readonly cfg: JiraConfig) {
    this.base = cfg.baseUrl.replace(/\/$/, '');
    this.headers = {
      Authorization: basicAuthHeader(cfg.email, cfg.apiToken),
      Accept: 'application/json',
    };
  }

  private toIncident(key: string, fields: any): ItsmIncident {
    const prioName = fields?.priority?.name as string | undefined;
    const prio = (Object.keys(JIRA_PRIORITY) as IncidentPriority[]).find(
      (k) => JIRA_PRIORITY[k] === prioName,
    ) ?? 'P3';
    const labels: string[] = fields?.labels ?? [];
    const corr = labels.find((l) => l.startsWith('itom-group-'))?.slice('itom-group-'.length);
    return {
      id: key,
      number: key,
      state: fields?.status?.name ?? 'Open',
      priority: prio,
      shortDescription: fields?.summary ?? '',
      correlationId: corr,
      url: `${this.base}/browse/${key}`,
    };
  }

  async createIncident(input: CreateIncidentInput): Promise<ItsmIncident> {
    const labels = ['itom'];
    if (input.correlationId) labels.push(`itom-group-${input.correlationId}`);
    const body = {
      fields: {
        project: { key: this.cfg.projectKey },
        summary: input.shortDescription,
        description: adf(input.description),
        issuetype: { name: this.cfg.issueType ?? 'Incident' },
        priority: { name: JIRA_PRIORITY[input.priority] },
        labels,
      },
    };
    const res = await requestJson<{ id: string; key: string }>(`${this.base}/rest/api/3/issue`, {
      method: 'POST',
      headers: this.headers,
      body: JSON.stringify(body),
    });
    // Fetch the created issue to return normalized fields.
    return this.fetchIssue(res.key);
  }

  async updateIncident(id: string, patch: UpdateIncidentInput): Promise<ItsmIncident> {
    const fields: Record<string, unknown> = {};
    if (patch.shortDescription) fields.summary = patch.shortDescription;
    if (patch.description) fields.description = adf(patch.description);
    if (patch.priority) fields.priority = { name: JIRA_PRIORITY[patch.priority] };
    await requestJson(`${this.base}/rest/api/3/issue/${id}`, {
      method: 'PUT',
      headers: this.headers,
      body: JSON.stringify({ fields }),
    });
    return this.fetchIssue(id);
  }

  async closeIncident(id: string, resolution: string): Promise<ItsmIncident> {
    // Add a closing comment, then attempt the configured workflow transition.
    await requestJson(`${this.base}/rest/api/3/issue/${id}/comment`, {
      method: 'POST',
      headers: this.headers,
      body: JSON.stringify({ body: adf(`Resolved by ITOM: ${resolution}`) }),
    });
    if (this.cfg.closeTransitionId) {
      await requestJson(`${this.base}/rest/api/3/issue/${id}/transitions`, {
        method: 'POST',
        headers: this.headers,
        body: JSON.stringify({ transition: { id: this.cfg.closeTransitionId } }),
      });
    }
    return this.fetchIssue(id);
  }

  async findIncidentByCorrelation(correlationId: string): Promise<ItsmIncident | null> {
    const jql = encodeURIComponent(
      `project = "${this.cfg.projectKey}" AND labels = "itom-group-${correlationId}"`,
    );
    const searchPath = this.cfg.searchPath ?? '/rest/api/3/search/jql';
    const res = await requestJson<{ issues: Array<{ key: string; fields: any }> }>(
      `${this.base}${searchPath}?jql=${jql}&maxResults=1&fields=summary,status,priority,labels`,
      { method: 'GET', headers: this.headers },
    );
    const first = res.issues[0];
    return first ? this.toIncident(first.key, first.fields) : null;
  }

  async getChangeRequest(id: string): Promise<ChangeRequest | null> {
    try {
      const issue = await this.fetchIssue(id);
      return {
        id: issue.id,
        number: issue.number,
        state: this.mapChangeState(issue.state),
        url: issue.url,
      };
    } catch {
      return null;
    }
  }

  async createChangeRequest(input: CreateChangeRequestInput): Promise<ChangeRequest> {
    const body = {
      fields: {
        project: { key: this.cfg.projectKey },
        summary: input.shortDescription,
        description: adf(input.description),
        issuetype: { name: this.cfg.changeIssueType ?? 'Change' },
        labels: ['itom', 'itom-change'],
      },
    };
    const res = await requestJson<{ id: string; key: string }>(`${this.base}/rest/api/3/issue`, {
      method: 'POST',
      headers: this.headers,
      body: JSON.stringify(body),
    });
    return {
      id: res.key,
      number: res.key,
      state: 'requested',
      ci: input.ci,
      url: `${this.base}/browse/${res.key}`,
    };
  }

  async upsertCi(_ci: CiRecord): Promise<void> {
    // Jira has no native CMDB. Use Jira Assets if you need this.
    throw new ItsmNotSupportedError('upsertCi (use Jira Assets)');
  }

  private async fetchIssue(key: string): Promise<ItsmIncident> {
    const res = await requestJson<{ key: string; fields: any }>(
      `${this.base}/rest/api/3/issue/${key}`,
      { method: 'GET', headers: this.headers },
    );
    return this.toIncident(res.key, res.fields);
  }

  private mapChangeState(status: string): ChangeRequest['state'] {
    const s = status.toLowerCase();
    if (s.includes('approved')) return 'approved';
    if (s.includes('reject')) return 'rejected';
    if (s.includes('implement') || s.includes('done') || s.includes('closed')) return 'implemented';
    if (s.includes('draft')) return 'draft';
    return 'requested';
  }
}
