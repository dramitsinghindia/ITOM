// Package adapters provides production-grade implementations of the pipeline
// ports backed by Redis, Kafka, HTTP services, etc.

package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"itom/go/pipeline"
)

// MaintenanceChecker checks for active maintenance windows via an HTTP service.
// Expected response: {"active": true, "window_id": "mw-1"}
type MaintenanceChecker struct {
	endpoint string
	client   *http.Client
}

type maintenanceResponse struct {
	Active   bool   `json:"active"`
	WindowID string `json:"window_id,omitempty"`
}

func NewMaintenanceChecker(endpoint string, timeout time.Duration) *MaintenanceChecker {
	return &MaintenanceChecker{
		endpoint: endpoint,
		client:   &http.Client{Timeout: timeout},
	}
}

func (m *MaintenanceChecker) ActiveWindow(ctx context.Context, tenantID, ciID string, at time.Time) (string, bool) {
	req, err := http.NewRequestWithContext(ctx, "GET", m.endpoint, nil)
	if err != nil {
		return "", false
	}
	q := req.URL.Query()
	q.Set("tenant_id", tenantID)
	q.Set("ci_id", ciID)
	q.Set("at", at.Format(time.RFC3339))
	req.URL.RawQuery = q.Encode()

	resp, err := m.client.Do(req)
	if err != nil {
		return "", false
	}
	defer io.Copy(io.Discard, resp.Body)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", false
	}

	var mr maintenanceResponse
	if err := json.NewDecoder(resp.Body).Decode(&mr); err != nil {
		return "", false
	}
	return mr.WindowID, mr.Active
}

// compile-time interface check
var _ pipeline.MaintenanceChecker = (*MaintenanceChecker)(nil)

var _ = fmt.Sprintf
