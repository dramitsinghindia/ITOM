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

// CMDBCIResolver resolves node names to CI IDs via an HTTP CMDB service.
// Expected response: {"ci_id": "ci-db", "ci_class": "database", ...}
type CMDBCIResolver struct {
	endpoint string
	client   *http.Client
}

func NewCMDBCIResolver(endpoint string, timeout time.Duration) *CMDBCIResolver {
	return &CMDBCIResolver{
		endpoint: endpoint,
		client:   &http.Client{Timeout: timeout},
	}
}

type cmdbResponse struct {
	CIID    string            `json:"ci_id"`
	CIClass string            `json:"ci_class"`
	Labels  map[string]string `json:"labels,omitempty"`
}

func (c *CMDBCIResolver) Resolve(ctx context.Context, tenantID, node string, labels map[string]string) (string, bool) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.endpoint, nil)
	if err != nil {
		return "", false
	}
	q := req.URL.Query()
	q.Set("node", node)
	q.Set("tenant_id", tenantID)
	req.URL.RawQuery = q.Encode()

	resp, err := c.client.Do(req)
	if err != nil {
		return "", false
	}
	defer io.Copy(io.Discard, resp.Body)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", false
	}

	var cr cmdbResponse
	if err := json.NewDecoder(resp.Body).Decode(&cr); err != nil {
		return "", false
	}
	if cr.CIID == "" {
		return "", false
	}
	return cr.CIID, true
}

// compile-time interface check
var _ pipeline.CIResolver = (*CMDBCIResolver)(nil)

var _ = fmt.Sprintf // keep fmt imported for future use
