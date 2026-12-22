package pipeline

import (
	"math"
	"strings"
	"sync"
)

func tokenizeForSimilarity(s string) map[string]struct{} {
	out := map[string]struct{}{}
	replacer := strings.NewReplacer("/", " ", "_", " ", "-", " ", ":", " ", ".", " ", ",", " ", "(", " ", ")", " ")
	for _, tok := range strings.Fields(strings.ToLower(replacer.Replace(s))) {
		if len(tok) >= 2 {
			out[tok] = struct{}{}
		}
	}
	return out
}

// SemanticAlertSimilarity computes a lightweight token Jaccard similarity (0..1)
// across alert check names and summaries when CMDB topology edges are absent.
func SemanticAlertSimilarity(a, b *Alert) float64 {
	if a == nil || b == nil {
		return 0
	}
	ta := tokenizeForSimilarity(a.CheckName + " " + a.Summary)
	tb := tokenizeForSimilarity(b.CheckName + " " + b.Summary)
	if len(ta) == 0 || len(tb) == 0 {
		return 0
	}
	inter := 0
	for k := range ta {
		if _, ok := tb[k]; ok {
			inter++
		}
	}
	union := len(ta) + len(tb) - inter
	if union == 0 {
		return 0
	}
	return float64(inter) / float64(union)
}

// ShouldGroupSemantically reports whether two alerts without a topology link
// exceed the semantic similarity threshold.
func ShouldGroupSemantically(a, b *Alert, threshold float64) bool {
	if threshold <= 0 {
		threshold = 0.5
	}
	return SemanticAlertSimilarity(a, b) >= threshold
}

// RCAFeedbackTuner maintains bounded per-(tenant, ci) score multipliers learned
// from SRE feedback so confirmed root causes rise and false positives fall.
type RCAFeedbackTuner struct {
	mu      sync.RWMutex
	weights map[string]float64
}

func NewRCAFeedbackTuner() *RCAFeedbackTuner {
	return &RCAFeedbackTuner{weights: map[string]float64{}}
}

func rcaKey(tenantID, ciID string) string {
	return tenantID + "|" + ciID
}

// RecordFeedback updates weights for predicted and actual root-cause CIs.
func (t *RCAFeedbackTuner) RecordFeedback(tenantID, predictedCI, actualCI string, accurate bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if accurate {
		t.adjustLocked(tenantID, predictedCI, 0.08)
		return
	}
	if predictedCI != "" {
		t.adjustLocked(tenantID, predictedCI, -0.08)
	}
	if actualCI != "" && actualCI != predictedCI {
		t.adjustLocked(tenantID, actualCI, 0.1)
	}
}

func (t *RCAFeedbackTuner) adjustLocked(tenantID, ciID string, delta float64) {
	k := rcaKey(tenantID, ciID)
	cur := t.weights[k]
	if cur == 0 {
		cur = 1.0
	}
	next := math.Max(0.5, math.Min(1.5, cur+delta))
	t.weights[k] = next
}

// Multiplier returns the current bounded weight (default 1.0).
func (t *RCAFeedbackTuner) Multiplier(tenantID, ciID string) float64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if w, ok := t.weights[rcaKey(tenantID, ciID)]; ok && w > 0 {
		return w
	}
	return 1.0
}

// Apply returns score adjusted by the learned multiplier, clamped to [0, 1].
func (t *RCAFeedbackTuner) Apply(tenantID, ciID string, baseScore float64) float64 {
	s := baseScore * t.Multiplier(tenantID, ciID)
	if s < 0 {
		return 0
	}
	if s > 1 {
		return 1
	}
	return s
}
