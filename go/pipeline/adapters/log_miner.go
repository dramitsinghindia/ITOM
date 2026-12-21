package adapters

import (
	"regexp"
	"sort"
	"strings"
)

var (
	reISO   = regexp.MustCompile(`\b\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?Z?\b`)
	reUUID  = regexp.MustCompile(`(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b`)
	reIPv4  = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}\b`)
	reHex   = regexp.MustCompile(`\b0x[0-9a-fA-F]+\b`)
	reNum   = regexp.MustCompile(`\b\d+(?:\.\d+)?\b`)
	reSpace = regexp.MustCompile(`\s+`)
)

// LogTemplateCluster groups structurally identical log lines after variable masking.
type LogTemplateCluster struct {
	Template string   `json:"template"`
	Count    int      `json:"count"`
	Services []string `json:"services"`
	Sample   string   `json:"sample"`
}

// MaskLogTemplate replaces high-cardinality tokens (timestamps, UUIDs, IPs, hex IDs, numbers)
// with stable placeholders so recurring error patterns cluster cleanly.
func MaskLogTemplate(line string) string {
	t := reISO.ReplaceAllString(line, "<TS>")
	t = reUUID.ReplaceAllString(t, "<UUID>")
	t = reIPv4.ReplaceAllString(t, "<IP>")
	t = reHex.ReplaceAllString(t, "<HEX>")
	t = reNum.ReplaceAllString(t, "<NUM>")
	return strings.TrimSpace(reSpace.ReplaceAllString(t, " "))
}

// ClusterLogEntries groups Loki error excerpts into ranked template clusters
// ordered by descending frequency (ties broken alphabetically for determinism).
func ClusterLogEntries(entries []CorrelatedLogEntry, maxClusters int) []LogTemplateCluster {
	if len(entries) == 0 {
		return nil
	}
	if maxClusters <= 0 {
		maxClusters = 10
	}
	type agg struct {
		template string
		count    int
		services map[string]struct{}
		sample   string
	}
	byTpl := map[string]*agg{}
	for _, e := range entries {
		tpl := MaskLogTemplate(e.Line)
		if tpl == "" {
			continue
		}
		a, ok := byTpl[tpl]
		if !ok {
			a = &agg{
				template: tpl,
				services: map[string]struct{}{},
				sample:   e.Line,
			}
			byTpl[tpl] = a
		}
		a.count++
		if e.Service != "" {
			a.services[e.Service] = struct{}{}
		}
	}
	out := make([]LogTemplateCluster, 0, len(byTpl))
	for _, a := range byTpl {
		svcs := make([]string, 0, len(a.services))
		for s := range a.services {
			svcs = append(svcs, s)
		}
		sort.Strings(svcs)
		out = append(out, LogTemplateCluster{
			Template: a.template,
			Count:    a.count,
			Services: svcs,
			Sample:   a.sample,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return out[i].Template < out[j].Template
	})
	if len(out) > maxClusters {
		out = out[:maxClusters]
	}
	return out
}
