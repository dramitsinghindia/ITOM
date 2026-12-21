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

// ChangeLookup checks for recent changes on a CI via an HTTP change service.
// Expected response: {"changed": true}
type ChangeLookup struct {
	endpoint string
	token    string
	client   *http.Client
}

type changeResponse struct {
	Changed bool `json:"changed"`
}

func NewChangeLookup(endpoint string, timeout time.Duration) *ChangeLookup {
	return &ChangeLookup{
		endpoint: endpoint,
		client:   &http.Client{Timeout: timeout},
	}
}

// WithToken configures an optional Bearer token for authenticated ITSM lookups.
func (c *ChangeLookup) WithToken(token string) *ChangeLookup {
	c.token = token
	return c
}

func (c *ChangeLookup) RecentChange(ctx context.Context, tenantID, ciID string, since time.Time) bool {
	req, err := http.NewRequestWithContext(ctx, "GET", c.endpoint, nil)
	if err != nil {
		return false
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	q := req.URL.Query()
	q.Set("tenant_id", tenantID)
	q.Set("ci_id", ciID)
	q.Set("since", since.Format(time.RFC3339))
	req.URL.RawQuery = q.Encode()

	resp, err := c.client.Do(req)
	if err != nil {
		return false
	}
	defer io.Copy(io.Discard, resp.Body)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return false
	}

	var cr struct {
		Changed bool `json:"changed"`
		Data    *struct {
			Changed bool `json:"changed"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&cr); err != nil {
		return false
	}
	if cr.Data != nil {
		return cr.Changed || cr.Data.Changed
	}
	return cr.Changed
}

// compile-time interface check
var _ pipeline.ChangeLookup = (*ChangeLookup)(nil)

var _ = fmt.Sprintf
