package main

import (
	"errors"
	"testing"
)

func TestOperationErrorRecorderPreservesStageAndFirstExample(t *testing.T) {
	var recorder operationErrorRecorder
	recorder.add("long_poll", errors.New("first failure"))
	recorder.add("long_poll", errors.New("second failure"))
	recorder.add("resource_sample", errors.New("metrics timeout"))

	total, counts, examples := recorder.snapshot()
	if total != 3 {
		t.Fatalf("total = %d, want 3", total)
	}
	if counts["long_poll"] != 2 || counts["resource_sample"] != 1 {
		t.Fatalf("counts = %#v", counts)
	}
	if examples["long_poll"] != "first failure" || examples["resource_sample"] != "metrics timeout" {
		t.Fatalf("examples = %#v", examples)
	}

	counts["long_poll"] = 99
	_, nextCounts, _ := recorder.snapshot()
	if nextCounts["long_poll"] != 2 {
		t.Fatalf("snapshot aliases recorder state: %#v", nextCounts)
	}
}
