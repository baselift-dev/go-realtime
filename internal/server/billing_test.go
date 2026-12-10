package server

import "testing"

func TestNonNegativeBillingDelta(t *testing.T) {
	if got := nonNegativeDelta(12, 5); got != 7 {
		t.Fatalf("delta=%v", got)
	}
	if got := nonNegativeDelta(2, 5); got != 2 {
		t.Fatalf("counter reset delta=%v", got)
	}
}
