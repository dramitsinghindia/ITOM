package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// CorrelatedLogEntry represents a log excerpt retrieved from Loki for RCA/PIR.
type CorrelatedLogEntry struct {
	Timestamp string `json:"timestamp"`
	Service   string `json:"service"`
	Line      string `json:"line"`
}

// LokiLogCorrelator queries Grafana Loki's HTTP API for error logs around
// impacted services within an incident window.
type LokiLogCorrelator struct {
	BaseURL string
	Client  *http.Client
}

func NewLokiLogCorrelator(baseURL string, timeout time.Duration) *LokiLogCorrelator {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return &LokiLogCorrelator{
		BaseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		Client:  &http.Client{Timeout: timeout},
	}
}

// QueryErrorBurst searches Loki for error/exception lines matching any candidate
// identifier between start and end timestamps (max limit lines).
func (l *LokiLogCorrelator) QueryErrorBurst(ctx context.Context, tenantID string, candidates []string, start, end time.Time, limit int) []CorrelatedLogEntry {
	if l == nil || l.BaseURL == "" || len(candidates) == 0 {
		return nil
	}
	if limit <= 0 {
		limit = 20
	}
	var escaped []string
	for _, c := range candidates {
		c = strings.TrimSpace(c)
		if c != "" {
			escaped = append(escaped, c)
		}
	}
	if len(escaped) == 0 {
		return nil
	}
	// Match error/exception/fatal lines mentioning impacted services/nodes
	logQL := fmt.Sprintf(`{job=~".+"} |~ "(?i)(error|exception|fatal|timeout|panic)" |~ %q`, strings.Join(escaped, "|"))
	q := url.Values{}
	q.Set("query", logQL)
	q.Set("start", fmt.Sprintf("%d", start.UnixNano()))
	q.Set("end", fmt.Sprintf("%d", end.UnixNano()))
	q.Set("limit", fmt.Sprintf("%d", limit))

	reqURL := fmt.Sprintf("%s/loki/api/v1/query_range?%s", l.BaseURL, q.Encode())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil
	}
	if tenantID != "" {
		req.Header.Set("X-Scope-OrgID", tenantID)
	}
	resp, err := l.Client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil
	}
	var decoded struct {
		Data struct {
			Result []struct {
				Stream map[string]string `json:"stream"`
				Values [][]string        `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&decoded); err != nil {
		return nil
	}
	var out []CorrelatedLogEntry
	for _, r := range decoded.Data.Result {
		svc := r.Stream["service_name"]
		if svc == "" {
			svc = r.Stream["service"]
		}
		if svc == "" {
			svc = r.Stream["job"]
		}
		for _, v := range r.Values {
			if len(v) < 2 {
				continue
			}
			out = append(out, CorrelatedLogEntry{
				Timestamp: v[0],
				Service:   svc,
				Line:      v[1],
			})
			if len(out) >= limit {
				return out
			}
		}
	}
	return out
}
