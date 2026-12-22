package pipeline

import (
	"sort"
	"sync"
)

// RunbookOutcome records a completed runbook execution for recommendation ranking.
type RunbookOutcome struct {
	TenantID   string
	CIID       string
	RunbookID  string
	Succeeded  bool
	DurationMs int64
}

// RunbookRecommendation ranks a candidate runbook by smoothed success rate and MTTR.
type RunbookRecommendation struct {
	RunbookID   string  `json:"runbook_id"`
	Runs        int     `json:"runs"`
	SuccessRate float64 `json:"success_rate"`
	AvgMTTRMs   float64 `json:"avg_mttr_ms"`
	RankScore   float64 `json:"rank_score"`
}

type rbStats struct {
	runs          int
	successes     int
	totalDuration int64
}

// RunbookRecommender learns per-(tenant, ci, runbook) reliability and speed.
type RunbookRecommender struct {
	mu    sync.RWMutex
	stats map[string]*rbStats
}

func NewRunbookRecommender() *RunbookRecommender {
	return &RunbookRecommender{stats: map[string]*rbStats{}}
}

func (r *RunbookRecommender) Record(o RunbookOutcome) {
	if o.RunbookID == "" {
		return
	}
	key := o.TenantID + "|" + o.CIID + "|" + o.RunbookID
	r.mu.Lock()
	defer r.mu.Unlock()
	st, ok := r.stats[key]
	if !ok {
		st = &rbStats{}
		r.stats[key] = st
	}
	st.runs++
	if o.Succeeded {
		st.successes++
	}
	if o.DurationMs > 0 {
		st.totalDuration += o.DurationMs
	}
}

// Recommend returns ranked runbooks for (tenantID, ciID), preferring high smoothed
// success rate and lower average duration (MTTR).
func (r *RunbookRecommender) Recommend(tenantID, ciID string, limit int) []RunbookRecommendation {
	if limit <= 0 {
		limit = 5
	}
	prefix := tenantID + "|" + ciID + "|"
	r.mu.RLock()
	defer r.mu.RUnlock()

	var out []RunbookRecommendation
	for k, st := range r.stats {
		if len(k) <= len(prefix) || k[:len(prefix)] != prefix {
			continue
		}
		rbID := k[len(prefix):]
		// Laplace-smoothed success rate avoids over-ranking a 1/1 fluke over 19/20.
		smoothed := float64(st.successes+1) / float64(st.runs+2)
		avgMTTR := float64(0)
		if st.runs > 0 {
			avgMTTR = float64(st.totalDuration) / float64(st.runs)
		}
		speedBonus := 1.0 / (1.0 + avgMTTR/60000.0)
		score := smoothed*0.8 + speedBonus*0.2
		out = append(out, RunbookRecommendation{
			RunbookID:   rbID,
			Runs:        st.runs,
			SuccessRate: float64(st.successes) / float64(st.runs),
			AvgMTTRMs:   avgMTTR,
			RankScore:   score,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].RankScore != out[j].RankScore {
			return out[i].RankScore > out[j].RankScore
		}
		return out[i].RunbookID < out[j].RunbookID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}
