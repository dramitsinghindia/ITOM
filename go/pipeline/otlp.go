// Package pipeline holds the alert pipeline core.
//
// This file provides a lightweight OTLP/HTTP JSON trace exporter (compatible
// with OpenTelemetry Collector, Grafana Tempo, Jaeger) using only net/http.

package pipeline

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// OTLPExporter exports HTTP request spans asynchronously to an OTLP/HTTP endpoint.
type OTLPExporter struct {
	Endpoint    string // e.g. http://tempo:4318
	ServiceName string
	client      *http.Client
}

func NewOTLPExporter(endpoint, serviceName string) *OTLPExporter {
	if strings.TrimSpace(endpoint) == "" {
		return nil
	}
	return &OTLPExporter{
		Endpoint:    strings.TrimRight(endpoint, "/"),
		ServiceName: serviceName,
		client:      &http.Client{Timeout: 3 * time.Second},
	}
}

func (o *OTLPExporter) EmitSpan(traceID, spanName string, start, end time.Time, attrs map[string]string) {
	if o == nil || o.Endpoint == "" {
		return
	}
	if len(traceID) != 32 {
		b := make([]byte, 16)
		_, _ = rand.Read(b)
		traceID = hex.EncodeToString(b)
	}
	sb := make([]byte, 8)
	_, _ = rand.Read(sb)
	spanID := hex.EncodeToString(sb)

	otlpAttrs := make([]map[string]interface{}, 0, len(attrs))
	for k, v := range attrs {
		otlpAttrs = append(otlpAttrs, map[string]interface{}{
			"key":   k,
			"value": map[string]string{"stringValue": v},
		})
	}

	payload := map[string]interface{}{
		"resourceSpans": []map[string]interface{}{
			{
				"resource": map[string]interface{}{
					"attributes": []map[string]interface{}{
						{"key": "service.name", "value": map[string]string{"stringValue": o.ServiceName}},
					},
				},
				"scopeSpans": []map[string]interface{}{
					{
						"scope": map[string]string{"name": "itom-pipeline"},
						"spans": []map[string]interface{}{
							{
								"traceId":           traceID,
								"spanId":            spanID,
								"name":              spanName,
								"kind":              2, // SERVER
								"startTimeUnixNano": strconv.FormatInt(start.UnixNano(), 10),
								"endTimeUnixNano":   strconv.FormatInt(end.UnixNano(), 10),
								"attributes":        otlpAttrs,
							},
						},
					},
				},
			},
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.Endpoint+"/v1/traces", bytes.NewReader(body))
		if err != nil {
			return
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := o.client.Do(req)
		if err == nil {
			resp.Body.Close()
		}
	}()
}
