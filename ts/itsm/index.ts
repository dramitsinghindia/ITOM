// ts/itsm/index.ts - public exports for the ITSM integration module.

export {
  type ItsmConnector,
  type ItsmIncident,
  type CreateIncidentInput,
  type UpdateIncidentInput,
  type IncidentPriority,
  type ChangeRequest,
  type ChangeState,
  type CreateChangeRequestInput,
  type CiRecord,
  ItsmNotSupportedError,
  ItsmHttpError,
  basicAuthHeader,
  requestJson,
} from './connector';
export { ServiceNowConnector, type ServiceNowConfig } from './servicenow';
export { JiraConnector, type JiraConfig } from './jira';
export { WebhookConnector, type WebhookConfig } from './webhook';
export {
  ItsmBridge,
  PipelinePoller,
  derivePriority,
  buildDescription,
  type ItsmBridgeOptions,
  type GroupOutcome,
  type PipelinePollerOptions,
} from './bridge';
// Aliased to avoid a duplicate `CorrelatedGroup` export when this module is
// re-exported alongside ts/glue (which also exports CorrelatedGroup).
export type { CorrelatedGroup as ItsmGroup } from './bridge';
