package server

import (
	"net/http/httptest"
	"testing"
)

func TestRequestIDPrecedenceAndValidation(t *testing.T) {
	tests := []struct {
		name     string
		headerID string
		baggage  string
		key      string
		want     string
	}{
		{name: "header", headerID: "header-request-id-123", key: "request-id", want: "header-request-id-123"},
		{name: "baggage wins", headerID: "header-request-id-123", baggage: "request-id=baggage-request-123", key: "request-id", want: "baggage-request-123"},
		{name: "encoded baggage", baggage: "other=a, request-id=encoded%2Drequest%2D123;property=value", key: "request-id", want: "encoded-request-123"},
		{name: "custom key", baggage: "trace-request=custom-request-123", key: "trace-request", want: "custom-request-123"},
		{name: "short baggage falls back", headerID: "header-request-id-123", baggage: "request-id=short", key: "request-id", want: "header-request-id-123"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r := httptest.NewRequest("GET", "/", nil)
			if test.headerID != "" {
				r.Header.Set("x-request-id", test.headerID)
			}
			if test.baggage != "" {
				r.Header.Set("baggage", test.baggage)
			}
			if got := requestID(r, test.key); got != test.want {
				t.Fatalf("request ID=%q want=%q", got, test.want)
			}
		})
	}
}

func TestRequestIDGeneratesTwentyCharacters(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	if got := requestID(r, "request-id"); len(got) != 20 {
		t.Fatalf("generated request ID length=%d value=%q", len(got), got)
	}
}
