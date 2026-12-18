// Package adapters provides periodic CMDB and topology synchronization from
// external enterprise inventory APIs (ServiceNow CMDB, Kubernetes discovery, etc.).

package adapters

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"itom/go/pipeline"
)

type SyncPayload struct {
	CIs []struct {
		TenantID string `json:"tenant_id"`
		Node     string `json:"node"`
		CIID     string `json:"ci_id"`
	} `json:"cis"`
	Edges map[string][]string `json:"edges"`
}

// CMDBSyncer periodically pulls CMDB node->CI bindings and topology edges into
// DynamicCIStore and DynamicTopo.
type CMDBSyncer struct {
	Endpoint string
	Interval time.Duration
	CIs      *pipeline.DynamicCIStore
	Topo     *pipeline.DynamicTopo
	Client   *http.Client
}

func (s *CMDBSyncer) SyncOnce(ctx context.Context) error {
	if s.Endpoint == "" {
		return nil
	}
	if s.Client == nil {
		s.Client = &http.Client{Timeout: 5 * time.Second}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.Endpoint, nil)
	if err != nil {
		return err
	}
	resp, err := s.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	var p SyncPayload
	if err := json.NewDecoder(resp.Body).Decode(&p); err != nil {
		return err
	}
	if s.CIs != nil {
		for _, c := range p.CIs {
			s.CIs.Bind(c.TenantID, c.Node, c.CIID)
		}
	}
	if s.Topo != nil && len(p.Edges) > 0 {
		s.Topo.ReplaceAll(p.Edges)
	}
	return nil
}

func (s *CMDBSyncer) Start(ctx context.Context) {
	if s.Endpoint == "" {
		return
	}
	interval := s.Interval
	if interval <= 0 {
		interval = time.Minute
	}
	go func() {
		_ = s.SyncOnce(ctx)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := s.SyncOnce(ctx); err != nil {
					slog.Warn("cmdb sync failed", "err", err)
				}
			}
		}
	}()
}
