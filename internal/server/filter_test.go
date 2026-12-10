package server

import (
	"testing"

	"github.com/supabase-community/go-realtime/internal/cdc"
)

func TestMatchFilterOperators(t *testing.T) {
	change := cdc.Change{New: map[string]any{"name": "Alice", "score": int64(42), "active": true, "deleted": nil}}
	tests := map[string]bool{
		"name=eq.Alice":                   true,
		"name=not.eq.Bob":                 true,
		"name=in.(Bob,Alice)":             true,
		"score=gte.40,score=lt.50":        true,
		"active=is.true":                  true,
		"deleted=is.null":                 true,
		"name=like.Ali%":                  true,
		"name=ilike.ali%":                 true,
		"name=match.^A.*e$":               true,
		"name=imatch.^a.*E$":              true,
		"name=isdistinct.Bob":             true,
		"name=eq.Bob":                     false,
		"score=gt.100":                    false,
		"name=in.(Bob,Carol),score=eq.42": false,
		"name=unsupported.value":          false,
	}
	for filter, want := range tests {
		if got := matchFilter(filter, change); got != want {
			t.Errorf("matchFilter(%q)=%v want %v", filter, got, want)
		}
	}
}
