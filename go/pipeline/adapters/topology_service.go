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

// TopologyService resolves CI dependencies via an HTTP topology service.
// Expected response: {"dependencies": [{"ci_id": "ci-api", "hop": 1}, ...]}
type TopologyService struct {
	endpoint string
	client   *http.Client
}

type topologyResponse struct {
	Dependencies []depEntry `json:"dependencies"`
}

type depEntry struct {
	CIID string `json:"ci_id"`
	Hop  int    `json:"hop"`
}

func NewTopologyService(endpoint string, timeout time.Duration) *TopologyService {
	return &TopologyService{
		endpoint: endpoint,
		client:   &http.Client{Timeout: timeout},
	}
}

func (t *TopologyService) Dependencies(ctx context.Context, tenantID, ciID string, maxHops int) (map[string]int, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", t.endpoint, nil)
	if err != nil {
		return nil, err
	}
	q := req.URL.Query()
	q.Set("tenant_id", tenantID)
	q.Set("ci_id", ciID)
	q.Set("max_hops", fmt.Sprintf("%d", maxHops))
	req.URL.RawQuery = q.Encode()

	resp, err := t.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer io.Copy(io.Discard, resp.Body)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("topology service returned %d", resp.StatusCode)
	}

	var tr topologyResponse
	if err := json.NewDecoder(resp.Body).Decode(&tr); err != nil {
		return nil, err
	}

	out := make(map[string]int, len(tr.Dependencies))
	for _, d := range tr.Dependencies {
		out[d.CIID] = d.Hop
	}
	return out, nil
}

// compile-time interface check
var _ pipeline.Topology = (*TopologyService)(nil)
