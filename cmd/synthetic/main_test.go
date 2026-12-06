package main

import "testing"

func TestSyntheticDetectionTargets(t *testing.T) {
	data := generate(2000, 0.05, 42)
	accuracy, falsePositiveRate, recall := evaluate(data).scores()
	if accuracy <= 0.70 {
		t.Errorf("accuracy %.4f is not above 0.70", accuracy)
	}
	if falsePositiveRate >= 0.10 {
		t.Errorf("false positive rate %.4f is not below 0.10", falsePositiveRate)
	}
	if recall <= 0.70 {
		t.Errorf("recall %.4f is too low for a useful detector", recall)
	}
}

func TestEvaluationWithoutAnomalies(t *testing.T) {
	data := generate(100, 0, 7)
	accuracy, falsePositiveRate, _ := evaluate(data).scores()
	if accuracy <= 0.90 || falsePositiveRate >= 0.10 {
		t.Fatalf("too many false positives: accuracy=%f FPR=%f", accuracy, falsePositiveRate)
	}
}
