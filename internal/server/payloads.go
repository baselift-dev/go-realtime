package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"strings"
)

var errInvalidReplay = errors.New("replay params are not valid")

type flexibleBool bool

func (b *flexibleBool) UnmarshalJSON(raw []byte) error {
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return err
	}
	switch v := value.(type) {
	case bool:
		*b = flexibleBool(v)
		return nil
	case string:
		switch strings.ToLower(v) {
		case "true":
			*b = true
			return nil
		case "false":
			*b = false
			return nil
		}
	}
	return fmt.Errorf("unable to parse, expected boolean")
}

type joinPayload struct {
	Config      *joinConfig `json:"config"`
	AccessToken *string     `json:"access_token"`
	UserToken   *string     `json:"user_token"`
}

type joinConfig struct {
	Broadcast       *broadcastConfig `json:"broadcast"`
	Presence        *presenceConfig  `json:"presence"`
	PostgresChanges []postgresChange `json:"postgres_changes"`
	Private         flexibleBool     `json:"private"`
}

type broadcastConfig struct {
	Ack    flexibleBool `json:"ack"`
	Self   flexibleBool `json:"self"`
	Replay *replay      `json:"replay"`
}

type replay struct {
	Since int64 `json:"since"`
	Limit int   `json:"limit"`
}

func (r *replay) UnmarshalJSON(raw []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return errInvalidReplay
	}
	since, ok := fields["since"]
	if !ok || json.Unmarshal(since, &r.Since) != nil {
		return errInvalidReplay
	}
	r.Limit = 25
	if limit, ok := fields["limit"]; ok && json.Unmarshal(limit, &r.Limit) != nil {
		return errInvalidReplay
	}
	return nil
}

type presenceConfig struct {
	Enabled flexibleBool `json:"enabled"`
	Key     any          `json:"key"`
}
type postgresChange struct {
	ID     uint32   `json:"id,omitempty"`
	Event  string   `json:"event,omitempty"`
	Schema string   `json:"schema,omitempty"`
	Table  string   `json:"table,omitempty"`
	Filter string   `json:"filter,omitempty"`
	Select []string `json:"select,omitempty"`
}

func decodeJoin(raw json.RawMessage) (joinPayload, error) {
	if len(raw) == 0 {
		return joinPayload{}, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var p joinPayload
	if err := dec.Decode(&p); err != nil {
		return p, err
	}
	if p.Config != nil {
		for i := range p.Config.PostgresChanges {
			change := &p.Config.PostgresChanges[i]
			switch strings.ToUpper(change.Event) {
			case "INSERT", "UPDATE", "DELETE":
				change.Event = strings.ToUpper(change.Event)
			default:
				change.Event = "*"
			}
			if change.Schema == "" && change.Table != "" {
				change.Schema = "public"
			}
			if change.Schema != "" && change.Table == "" {
				change.Table = "*"
			}
			change.ID = postgresChangeID(*change)
		}
	}
	return p, nil
}

func postgresChangeID(change postgresChange) uint32 {
	change.ID = 0
	raw, _ := json.Marshal(change)
	hash := fnv.New32a()
	_, _ = hash.Write(raw)
	// Native IDs are :erlang.phash2/1 integers in the default 2^27 range.
	// The Go hash is deterministic over the normalized params and retains the
	// same wire type/range; clients only use it as an opaque correlation ID.
	id := hash.Sum32() % (1 << 27)
	if id == 0 {
		return 1
	}
	return id
}

func (p joinPayload) private() bool { return p.Config != nil && bool(p.Config.Private) }
func (p joinPayload) ack() bool {
	return p.Config != nil && p.Config.Broadcast != nil && bool(p.Config.Broadcast.Ack)
}
func (p joinPayload) self() bool {
	return p.Config != nil && p.Config.Broadcast != nil && bool(p.Config.Broadcast.Self)
}
func (p joinPayload) presenceEnabled() bool {
	return p.Config != nil && p.Config.Presence != nil && bool(p.Config.Presence.Enabled)
}
func (p joinPayload) presenceKey() any {
	if p.Config == nil || p.Config.Presence == nil {
		return nil
	}
	return p.Config.Presence.Key
}
func (p joinPayload) changes() []postgresChange {
	if p.Config == nil {
		return nil
	}
	return p.Config.PostgresChanges
}
