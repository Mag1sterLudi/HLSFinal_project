package analytics

import (
	"math"
	"sync"
	"testing"
	"time"
)

func metric(rps float64) Metric {
	return Metric{Timestamp: time.Now(), CPU: 50, RPS: rps}
}

func fill(a *Analyzer, values ...float64) {
	for _, value := range values {
		a.Process(metric(value))
	}
}

func TestRollingWindow(t *testing.T) {
	a := New()
	for i := 0; i < WindowSize; i++ {
		a.Process(Metric{CPU: 40, RPS: 100})
	}
	for i := 0; i < 10; i++ {
		a.Process(Metric{CPU: 60, RPS: 200})
	}

	got := a.Snapshot()
	if got.Events != 60 || got.WindowSize != WindowSize {
		t.Fatalf("unexpected counters: %+v", got)
	}
	if got.RollingRPS != 120 || got.RollingCPU != 44 {
		t.Fatalf("unexpected rolling averages: %+v", got)
	}
}

func TestWarmupDoesNotDetectAnomalies(t *testing.T) {
	a := New()
	for i := 0; i < WindowSize-1; i++ {
		got := a.Process(metric(float64(i * 1000)))
		if got.Anomaly || got.ZScore != nil {
			t.Fatalf("event %d was analyzed before the baseline was ready", i)
		}
	}
}

func TestZScoreThresholdIsStrict(t *testing.T) {
	values := make([]float64, 0, WindowSize)
	for i := 0; i < WindowSize/2; i++ {
		values = append(values, 90, 110)
	}

	atThreshold := New()
	fill(atThreshold, values...)
	got := atThreshold.Process(metric(120))
	if got.ZScore == nil || math.Abs(*got.ZScore-2) > 1e-12 || got.Anomaly {
		t.Fatalf("z=2 must not be an anomaly: %+v", got)
	}

	aboveThreshold := New()
	fill(aboveThreshold, values...)
	got = aboveThreshold.Process(metric(120.01))
	if !got.Anomaly || got.ZScore == nil || *got.ZScore <= 2 {
		t.Fatalf("z>2 must be an anomaly: %+v", got)
	}
}

func TestZeroStandardDeviation(t *testing.T) {
	a := New()
	for i := 0; i < WindowSize; i++ {
		a.Process(metric(100))
	}

	got := a.Process(metric(100))
	if got.Anomaly || got.ZScore != nil || got.BaselineStdDev != 0 {
		t.Fatalf("equal value with zero deviation: %+v", got)
	}

	a = New()
	for i := 0; i < WindowSize; i++ {
		a.Process(metric(100))
	}
	got = a.Process(metric(101))
	if !got.Anomaly || got.ZScore != nil || got.BaselineStdDev != 0 {
		t.Fatalf("changed value with zero deviation: %+v", got)
	}
}

func TestConcurrentProcessing(t *testing.T) {
	a := New()
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				a.Process(metric(100))
				a.Snapshot()
			}
		}()
	}
	wg.Wait()
	if got := a.Snapshot().Events; got != 1000 {
		t.Fatalf("got %d events, want 1000", got)
	}
}
