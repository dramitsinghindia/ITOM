// Package pipeline holds the alert pipeline core.
//
// This file implements a thread-safe rolling statistical baseline anomaly detector
// using Welford's online algorithm to score numeric metric/anomaly events (z-score)
// before alert deduplication/correlation.
package pipeline

import (
	"fmt"
	"math"
	"strconv"
	"sync"
)

// AnomalyResult describes the statistical deviation of a metric observation
// against its rolling baseline for (tenantID, ciOrNode, checkName).
type AnomalyResult struct {
	SampleCount    int     `json:"sample_count"`
	BaselineMean   float64 `json:"baseline_mean"`
	BaselineStdDev float64 `json:"baseline_stddev"`
	ZScore         float64 `json:"z_score"`
	IsAnomaly      bool    `json:"is_anomaly"`
}

type welfordStats struct {
	count int
	mean  float64
	m2    float64
}

// AnomalyDetector maintains rolling baselines per (tenant, entity, check)
// and flags observations exceeding ZThreshold once MinSamples are collected.
type AnomalyDetector struct {
	MinSamples int
	ZThreshold float64

	mu    sync.Mutex
	stats map[string]*welfordStats
}

// NewAnomalyDetector creates an AnomalyDetector with sensible defaults
// (minSamples=5, zThreshold=3.0).
func NewAnomalyDetector(minSamples int, zThreshold float64) *AnomalyDetector {
	if minSamples <= 0 {
		minSamples = 5
	}
	if zThreshold <= 0 {
		zThreshold = 3.0
	}
	return &AnomalyDetector{
		MinSamples: minSamples,
		ZThreshold: zThreshold,
		stats:      map[string]*welfordStats{},
	}
}

// Observe records a metric sample and reports whether it deviates statistically
// from the prior baseline (computed BEFORE updating the running moments so an
// extreme spike doesn't mask itself).
func (d *AnomalyDetector) Observe(tenantID, entity, check string, value float64) AnomalyResult {
	key := tenantID + "|" + entity + "|" + check
	d.mu.Lock()
	defer d.mu.Unlock()

	st, ok := d.stats[key]
	if !ok {
		st = &welfordStats{}
		d.stats[key] = st
	}

	res := AnomalyResult{SampleCount: st.count, BaselineMean: st.mean}
	if st.count >= d.MinSamples {
		variance := st.m2 / float64(st.count-1)
		stddev := math.Sqrt(variance)
		res.BaselineStdDev = stddev
		if stddev > 1e-9 {
			res.ZScore = math.Abs(value-st.mean) / stddev
			res.IsAnomaly = res.ZScore >= d.ZThreshold
		} else if math.Abs(value-st.mean) > 1e-9 {
			// Constant baseline suddenly changes -> high anomaly
			res.ZScore = d.ZThreshold + 1.0
			res.IsAnomaly = true
		}
	}

	// Don't poison baseline with extreme spikes after baseline maturity.
	if !res.IsAnomaly {
		st.count++
		delta := value - st.mean
		st.mean += delta / float64(st.count)
		delta2 := value - st.mean
		st.m2 += delta * delta2
	}
	res.SampleCount = st.count
	return res
}

// EvaluateEvent inspects e.Labels["metric_value"] (or "value") when present
// and annotates e.Labels with anomaly_zscore, baseline_mean, and anomaly_detected.
func (d *AnomalyDetector) EvaluateEvent(e *Event) *AnomalyResult {
	if d == nil || e == nil || len(e.Labels) == 0 {
		return nil
	}
	raw := e.Labels["metric_value"]
	if raw == "" {
		raw = e.Labels["value"]
	}
	if raw == "" {
		return nil
	}
	val, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return nil
	}
	entity := e.CIID
	if entity == "" {
		entity = e.Node
	}
	res := d.Observe(e.TenantID, entity, e.CheckName, val)
	e.Labels["anomaly_zscore"] = fmt.Sprintf("%.2f", res.ZScore)
	e.Labels["baseline_mean"] = fmt.Sprintf("%.2f", res.BaselineMean)
	if res.IsAnomaly {
		e.Labels["anomaly_detected"] = "true"
	} else {
		e.Labels["anomaly_detected"] = "false"
	}
	return &res
}
