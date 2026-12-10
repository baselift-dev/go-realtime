package server

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/supabase-community/go-realtime/internal/auth"
)

func TestChannelTokenCheckDelay(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	tests := []struct {
		name   string
		claims auth.Claims
		want   time.Duration
	}{
		{name: "near expiry", claims: auth.Claims{"exp": float64(now.Unix() + 2)}, want: 2 * time.Second},
		{name: "periodic recheck", claims: auth.Claims{"exp": now.Add(time.Hour).Unix()}, want: 5 * time.Minute},
		{name: "expired", claims: auth.Claims{"exp": json.Number("1699999999")}, want: -time.Second},
		{name: "unknown representation", claims: auth.Claims{"exp": "1700000002"}, want: 5 * time.Minute},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := channelTokenCheckDelay(test.claims, now); got != test.want {
				t.Fatalf("delay=%s want=%s", got, test.want)
			}
		})
	}
}
