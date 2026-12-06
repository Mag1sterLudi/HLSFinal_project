package analytics

import (
	"math"
	"sync"
	"time"
)

const WindowSize = 50

type Metric struct {
	Timestamp time.Time `json:"timestamp"`
	CPU       float64   `json:"CPU"`
	RPS       float64   `json:"RPS"`
}

type Snapshot struct {
	Events         uint64   `json:"events"`
	WindowSize     int      `json:"window_size"`
	RollingRPS     float64  `json:"rolling_rps"`
	RollingCPU     float64  `json:"rolling_cpu"`
	CurrentRPS     float64  `json:"current_rps"`
	BaselineMean   float64  `json:"baseline_mean"`
	BaselineStdDev float64  `json:"baseline_stddev"`
	ZScore         *float64 `json:"z_score"`
	Anomaly        bool     `json:"anomaly"`
	Anomalies      uint64   `json:"anomalies"`
}

type Analyzer struct {
	mu         sync.RWMutex
	window     [WindowSize]Metric
	next       int
	count      int
	sumRPS     float64
	sumCPU     float64
	sumSquares float64
	snapshot   Snapshot
}

func New() *Analyzer {
	return &Analyzer{}
}

// Process compares a value with the previous window and then adds it to the window.
func (a *Analyzer) Process(metric Metric) Snapshot {
	a.mu.Lock()
	defer a.mu.Unlock()

	result := Snapshot{
		Events:     a.snapshot.Events + 1,
		CurrentRPS: metric.RPS,
		Anomalies:  a.snapshot.Anomalies,
	}

	if a.count == WindowSize {
		n := float64(WindowSize)
		result.BaselineMean = a.sumRPS / n
		variance := (a.sumSquares - a.sumRPS*a.sumRPS/n) / n
		if variance < 0 {
			variance = 0
		}
		result.BaselineStdDev = math.Sqrt(variance)

		if result.BaselineStdDev == 0 {
			result.Anomaly = metric.RPS != result.BaselineMean
		} else {
			z := math.Abs(metric.RPS-result.BaselineMean) / result.BaselineStdDev
			result.ZScore = &z
			result.Anomaly = z > 2
		}
	}

	if a.count == WindowSize {
		old := a.window[a.next]
		a.sumRPS -= old.RPS
		a.sumCPU -= old.CPU
		a.sumSquares -= old.RPS * old.RPS
	} else {
		a.count++
	}

	a.window[a.next] = metric
	a.next = (a.next + 1) % WindowSize
	a.sumRPS += metric.RPS
	a.sumCPU += metric.CPU
	a.sumSquares += metric.RPS * metric.RPS

	if result.Anomaly {
		result.Anomalies++
	}
	result.WindowSize = a.count
	result.RollingRPS = a.sumRPS / float64(a.count)
	result.RollingCPU = a.sumCPU / float64(a.count)
	a.snapshot = result
	return result
}

func (a *Analyzer) Snapshot() Snapshot {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.snapshot
}
