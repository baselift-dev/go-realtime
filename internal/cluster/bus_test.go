package cluster

import (
	"errors"
	"testing"
)

func TestPersistedEventIsSeenOnlyAfterHandlerSucceeds(t *testing.T) {
	want := errors.New("transient handler failure")
	calls := 0
	b := &Bus{
		nodeID:     "receiver",
		seenEvents: map[string]int64{},
		handle: func(Event) error {
			calls++
			if calls == 1 {
				return want
			}
			return nil
		},
	}
	event := Event{ID: "event-1", Seq: 42, Source: "sender", Kind: "cdc_changes"}
	if err := b.deliverPersisted(event); !errors.Is(err, want) {
		t.Fatalf("first delivery error = %v, want %v", err, want)
	}
	if b.eventCursor != 0 || len(b.seenEvents) != 0 {
		t.Fatalf("failed delivery was acknowledged: cursor=%d seen=%v", b.eventCursor, b.seenEvents)
	}
	if err := b.deliverPersisted(event); err != nil {
		t.Fatalf("retry delivery: %v", err)
	}
	if b.eventCursor != event.Seq || b.seenEvents[event.ID] != event.Seq {
		t.Fatalf("successful delivery was not acknowledged: cursor=%d seen=%v", b.eventCursor, b.seenEvents)
	}
	if err := b.deliverPersisted(event); err != nil {
		t.Fatalf("duplicate delivery: %v", err)
	}
	if calls != 2 {
		t.Fatalf("handler calls = %d, want 2", calls)
	}
}
