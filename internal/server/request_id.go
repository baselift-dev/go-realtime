package server

import (
	"crypto/rand"
	"encoding/base64"
	"net/http"
	"net/url"
	"strings"
)

func requestID(r *http.Request, baggageKey string) string {
	if value := baggageRequestID(r.Header.Values("baggage"), baggageKey); len(value) >= 10 && len(value) <= 200 {
		return value
	}
	if value := r.Header.Get("x-request-id"); len(value) >= 20 && len(value) <= 200 {
		return value
	}
	raw := make([]byte, 15)
	if _, err := rand.Read(raw); err == nil {
		return base64.RawURLEncoding.EncodeToString(raw)
	}
	return "go-realtime-request-id"
}

func baggageRequestID(headers []string, wanted string) string {
	for _, header := range headers {
		for _, member := range strings.Split(header, ",") {
			pair := strings.SplitN(strings.TrimSpace(member), "=", 2)
			if len(pair) != 2 || pair[0] != wanted {
				continue
			}
			encoded := strings.TrimSpace(strings.SplitN(pair[1], ";", 2)[0])
			value, err := url.PathUnescape(encoded)
			if err == nil {
				return value
			}
		}
	}
	return ""
}
