package pipeline

import (
	"testing"
	"time"
)

func TestSeasonalAnomalyDetectorSeparatesHourOfWeekBuckets(t *testing.T) {
	det := NewSeasonalAnomalyDetector(4, 3.0)

	// Monday 09:00 UTC peak traffic (~80%)
	monPeak := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)
	for _, v := range []float64{79, 80, 81, 80} {
		r := det.ObserveAt("t1", "api", "cpu", monPeak, v)
		if r.IsAnomaly {
			t.Fatalf("unexpected anomaly during Monday peak baseline: %+v", r)
		}
	}

	// Sunday 03:00 UTC quiet traffic (~10%)
	sunQuiet := time.Date(2026, 12, 6, 3, 0, 0, 0, time.UTC)
	for _, v := range []float64{9, 10, 11, 10} {
		r := det.ObserveAt("t1", "api", "cpu", sunQuiet, v)
		if r.IsAnomaly {
			t.Fatalf("unexpected anomaly during Sunday quiet baseline: %+v", r)
		}
	}

	// 80% on Monday morning is normal; 80% on Sunday 3am is anomalous
	if r := det.ObserveAt("t1", "api", "cpu", monPeak, 80.5); r.IsAnomaly {
		t.Fatalf("expected normal Monday peak observation, got %+v", r)
	}
	if r := det.ObserveAt("t1", "api", "cpu", sunQuiet, 80.5); !r.IsAnomaly {
		t.Fatalf("expected anomaly on Sunday 3am spike, got %+v", r)
	}
}
