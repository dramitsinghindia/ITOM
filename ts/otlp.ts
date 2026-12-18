// ts/otlp.ts - Lightweight OTLP/HTTP JSON trace exporter for Tempo/Jaeger/OTel.

import * as crypto from 'crypto';

export class OTLPExporter {
  private readonly endpoint: string;
  private readonly serviceName: string;

  constructor(endpoint: string, serviceName = 'itom-orchestrator') {
    this.endpoint = endpoint.replace(/\/$/, '');
    this.serviceName = serviceName;
  }

  emitSpan(traceId: string, name: string, startMs: number, endMs: number, attrs: Record<string, string>): void {
    if (!this.endpoint) return;
    const validTraceId = traceId.length === 32 ? traceId : crypto.randomBytes(16).toString('hex');
    const spanId = crypto.randomBytes(8).toString('hex');
    const attributes = Object.entries(attrs).map(([key, stringValue]) => ({
      key,
      value: { stringValue },
    }));

    const payload = {
      resourceSpans: [
        {
          resource: {
            attributes: [{ key: 'service.name', value: { stringValue: this.serviceName } }],
          },
          scopeSpans: [
            {
              scope: { name: 'itom-orchestrator' },
              spans: [
                {
                  traceId: validTraceId,
                  spanId,
                  name,
                  kind: 2,
                  startTimeUnixNano: String(startMs * 1_000_000),
                  endTimeUnixNano: String(endMs * 1_000_000),
                  attributes,
                },
              ],
            },
          ],
        },
      ],
    };

    fetch(`${this.endpoint}/v1/traces`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    }).catch(() => {});
  }
}
