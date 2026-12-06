package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"os"
	"strconv"
	"time"

	"simple-service/internal/analytics"
)

type labeledMetric struct {
	metric  analytics.Metric
	anomaly bool
}

type evaluation struct {
	truePositive  int
	trueNegative  int
	falsePositive int
	falseNegative int
}

func main() {
	events := flag.Int("events", 2000, "number of generated events")
	anomalyRate := flag.Float64("anomaly-rate", 0.05, "share of anomalous events after warmup")
	seed := flag.Int64("seed", 42, "random seed")
	output := flag.String("output", "synthetic.csv", "output CSV file")
	flag.Parse()

	if *events <= analytics.WindowSize || *anomalyRate < 0 || *anomalyRate > 1 {
		fatalf("events must exceed %d and anomaly-rate must be between 0 and 1", analytics.WindowSize)
	}
	data := generate(*events, *anomalyRate, *seed)
	if err := saveCSV(*output, data); err != nil {
		fatalf("save CSV: %v", err)
	}
	result := evaluate(data)
	accuracy, falsePositiveRate, recall := result.scores()

	fmt.Printf("events=%d actual_anomalies=%d\n", len(data), result.truePositive+result.falseNegative)
	fmt.Printf("TP=%d TN=%d FP=%d FN=%d\n", result.truePositive, result.trueNegative, result.falsePositive, result.falseNegative)
	fmt.Printf("accuracy=%.4f (target > 0.70)\n", accuracy)
	fmt.Printf("false_positive_rate=%.4f (target < 0.10)\n", falsePositiveRate)
	fmt.Printf("recall=%.4f\n", recall)
	fmt.Printf("csv=%s\n", *output)
	if accuracy <= 0.70 || falsePositiveRate >= 0.10 {
		os.Exit(1)
	}
}

func generate(count int, anomalyRate float64, seed int64) []labeledMetric {
	random := rand.New(rand.NewSource(seed))
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	data := make([]labeledMetric, count)
	for i := range data {
		rps := 100 + random.NormFloat64()*2
		anomaly := i >= analytics.WindowSize && random.Float64() < anomalyRate
		if anomaly {
			rps *= 3
		}
		data[i] = labeledMetric{
			metric: analytics.Metric{
				Timestamp: start.Add(time.Duration(i) * time.Second),
				CPU:       math.Min(95, 15+rps*0.3+random.NormFloat64()),
				RPS:       rps,
			},
			anomaly: anomaly,
		}
	}
	return data
}

func evaluate(data []labeledMetric) evaluation {
	analyzer := analytics.New()
	var result evaluation
	for _, item := range data {
		predicted := analyzer.Process(item.metric).Anomaly
		switch {
		case item.anomaly && predicted:
			result.truePositive++
		case item.anomaly:
			result.falseNegative++
		case predicted:
			result.falsePositive++
		default:
			result.trueNegative++
		}
	}
	return result
}

func (e evaluation) scores() (accuracy, falsePositiveRate, recall float64) {
	total := e.truePositive + e.trueNegative + e.falsePositive + e.falseNegative
	accuracy = float64(e.truePositive+e.trueNegative) / float64(total)
	if negatives := e.falsePositive + e.trueNegative; negatives > 0 {
		falsePositiveRate = float64(e.falsePositive) / float64(negatives)
	}
	if positives := e.truePositive + e.falseNegative; positives > 0 {
		recall = float64(e.truePositive) / float64(positives)
	}
	return accuracy, falsePositiveRate, recall
}

func saveCSV(path string, data []labeledMetric) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	writer := csv.NewWriter(file)
	if err := writer.Write([]string{"timestamp", "CPU", "RPS", "anomaly"}); err != nil {
		file.Close()
		return err
	}
	for _, item := range data {
		record := []string{
			item.metric.Timestamp.Format(time.RFC3339),
			strconv.FormatFloat(item.metric.CPU, 'f', 4, 64),
			strconv.FormatFloat(item.metric.RPS, 'f', 4, 64),
			strconv.FormatBool(item.anomaly),
		}
		if err := writer.Write(record); err != nil {
			file.Close()
			return err
		}
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
