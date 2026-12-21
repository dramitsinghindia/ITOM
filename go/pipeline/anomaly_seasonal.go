package pipeline

import (
	"fmt"
	"math"
	"sync"
	"time"
)

// SeasonalAnomalyDetector tracks rolling Welford baselines per
// (tenant, entity, check, hour-of-week) so diurnal and weekly traffic cycles
// do not trigger false-positive anomaly alerts.
type SeasonalAnomalyDetector struct {
	MinSamples int
	ZThreshold float64

	mu    sync.Mutex
	stats map[string]*welfordStats
}

func NewSeasonalAnomalyDetector(minSamples int, zThreshold float64) *SeasonalAnomalyDetector {
	if minSamples <= 0 {
		minSamples = 4
	}
	if zThreshold <= 0 {
		zThreshold = 3.0
	}
	return &SeasonalAnomalyDetector{
		MinSamples: minSamples,
		ZThreshold: zThreshold,
		stats:      map[string]*welfordStats{},
	}
}

func hourOfWeekBucket(ts time.Time) int {
	u := ts.UTC()
	return int(u.Weekday())*24 + u.Hour()
}

// ObserveAt scores value against the historical baseline for ts's hour-of-week bucket.
func (d *SeasonalAnomalyDetector) ObserveAt(tenantID, entity, check string, ts time.Time, value float64) AnomalyResult {
	bucket := hourOfWeekBucket(ts)
	key := fmt.Sprintf("%s|%s|%s|how:%d", tenantID, entity, check, bucket)

	d.mu.Lock()
	defer d.mu.Unlock()

	st, ok := d.stats[key]
	if !ok {
		st = &welfordStats{}
		d.stats[key] = st
	}

	res := AnomalyResult{SampleCount: st.count, BaselineMean: st.mean}
	if st.count >= d.MinSamples {
		stddev := math.Sqrt(st.m2 / float64(st.count-1))
		res.BaselineStdDev = stddev
		if stddev > 1e-9 {
			res.ZScore = math.Abs(value-st.mean) / stddev
			res.IsAnomaly = res.ZScore >= d.ZThreshold
		} else if math.Abs(value-st.mean) > 1e-9 {
			res.ZScore = d.ZThreshold + 1.0
			res.IsAnomaly = true
		}
	}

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
