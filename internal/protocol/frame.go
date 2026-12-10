package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
)

const (
	BinaryPush          byte = 0
	BinaryReply         byte = 1
	BinaryBroadcast     byte = 2
	BinaryUserPush      byte = 3
	BinaryUserBroadcast byte = 4
)

var ErrInvalidFrame = errors.New("invalid phoenix frame")

type Frame struct {
	JoinRef  any
	Ref      any
	Topic    string
	Event    string
	Payload  json.RawMessage
	Binary   []byte
	Encoding byte
	Metadata json.RawMessage
	Kind     byte
	// WireBinary distinguishes a type-0 binary frame from a text frame, whose
	// zero-value Kind is also BinaryPush. It is required for valid empty binary
	// payloads, where len(Binary) cannot identify the transport.
	WireBinary bool
}

func DecodeText(data []byte) (Frame, error) {
	if len(data) > 0 && data[0] == '{' {
		var wire struct {
			JoinRef any             `json:"join_ref"`
			Ref     any             `json:"ref"`
			Topic   string          `json:"topic"`
			Event   string          `json:"event"`
			Payload json.RawMessage `json:"payload"`
		}
		if err := json.Unmarshal(data, &wire); err != nil || wire.Topic == "" || wire.Event == "" {
			return Frame{}, ErrInvalidFrame
		}
		return Frame{JoinRef: wire.JoinRef, Ref: wire.Ref, Topic: wire.Topic, Event: wire.Event, Payload: wire.Payload}, nil
	}
	var fields []json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || len(fields) < 5 {
		return Frame{}, ErrInvalidFrame
	}
	var f Frame
	if err := json.Unmarshal(fields[0], &f.JoinRef); err != nil {
		return f, ErrInvalidFrame
	}
	if err := json.Unmarshal(fields[1], &f.Ref); err != nil {
		return f, ErrInvalidFrame
	}
	if err := json.Unmarshal(fields[2], &f.Topic); err != nil {
		return f, ErrInvalidFrame
	}
	if err := json.Unmarshal(fields[3], &f.Event); err != nil {
		return f, ErrInvalidFrame
	}
	f.Payload = append(json.RawMessage(nil), fields[4]...)
	return f, nil
}

func EncodeTextV1(f Frame) ([]byte, error) {
	payload := f.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	ref := f.Ref
	// Phoenix V1 has no join_ref field. For channel messages such as
	// phx_close, its serializer carries the message join ref in ref instead.
	// Presence state/diff frames are server broadcasts and keep a JSON null ref
	// even though their internal frame may carry the channel join ref for V2.
	if ref == nil && f.Event != "presence_state" && f.Event != "presence_diff" {
		ref = f.JoinRef
	}
	return json.Marshal(struct {
		Topic   string          `json:"topic"`
		Event   string          `json:"event"`
		Payload json.RawMessage `json:"payload"`
		Ref     any             `json:"ref"`
	}{f.Topic, f.Event, payload, ref})
}

func EncodeText(f Frame) ([]byte, error) {
	payload := f.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	return json.Marshal([]any{f.JoinRef, f.Ref, f.Topic, f.Event, payload})
}

func Reply(joinRef, ref any, topic, status string, response any) Frame {
	payload, _ := json.Marshal(map[string]any{"status": status, "response": response})
	return Frame{JoinRef: joinRef, Ref: ref, Topic: topic, Event: "phx_reply", Payload: payload}
}

func Message(topic, event string, payload any) Frame {
	raw, _ := json.Marshal(payload)
	return Frame{Topic: topic, Event: event, Payload: raw}
}

func DecodeBinary(data []byte) (Frame, error) {
	if len(data) < 1 {
		return Frame{}, ErrInvalidFrame
	}
	f := Frame{Kind: data[0], WireBinary: true}
	switch f.Kind {
	case BinaryPush:
		if len(data) < 5 {
			return f, ErrInvalidFrame
		}
		lens := []int{int(data[1]), int(data[2]), int(data[3]), int(data[4])}
		parts, rest, ok := split(data[5:], lens)
		if !ok {
			return f, ErrInvalidFrame
		}
		f.JoinRef, f.Ref, f.Topic, f.Event = string(parts[0]), string(parts[1]), string(parts[2]), string(parts[3])
		f.Binary = rest
	case BinaryUserPush:
		if len(data) < 7 {
			return f, ErrInvalidFrame
		}
		lens := []int{int(data[1]), int(data[2]), int(data[3]), int(data[4]), int(data[5])}
		f.Encoding = data[6]
		parts, rest, ok := split(data[7:], lens)
		if !ok {
			return f, ErrInvalidFrame
		}
		f.JoinRef, f.Ref, f.Topic, f.Event = string(parts[0]), string(parts[1]), string(parts[2]), "broadcast"
		f.Metadata = append(json.RawMessage(nil), parts[4]...)
		f.Binary = rest
		// user event is carried independently of the Phoenix event
		f.Payload, _ = json.Marshal(map[string]any{"event": string(parts[3])})
	default:
		return f, fmt.Errorf("%w: unsupported client type %d", ErrInvalidFrame, f.Kind)
	}
	return f, nil
}

func EncodeBinaryReply(joinRef, ref, topic, status string, payload []byte) ([]byte, error) {
	parts := []string{joinRef, ref, topic, status}
	if err := checkU8(parts...); err != nil {
		return nil, err
	}
	out := []byte{BinaryReply, byte(len(parts[0])), byte(len(parts[1])), byte(len(parts[2])), byte(len(parts[3]))}
	for _, p := range parts {
		out = append(out, p...)
	}
	return append(out, payload...), nil
}

func EncodeBinaryBroadcast(topic, event string, payload []byte) ([]byte, error) {
	if err := checkU8(topic, event); err != nil {
		return nil, err
	}
	out := []byte{BinaryBroadcast, byte(len(topic)), byte(len(event))}
	out = append(out, topic...)
	out = append(out, event...)
	return append(out, payload...), nil
}

func EncodeUserBroadcast(topic, event string, encoding byte, metadata, payload []byte) ([]byte, error) {
	if err := checkU8(topic, event); err != nil {
		return nil, err
	}
	if len(metadata) > 255 {
		return nil, fmt.Errorf("metadata exceeds 255 bytes")
	}
	out := []byte{BinaryUserBroadcast, byte(len(topic)), byte(len(event)), byte(len(metadata)), encoding}
	out = append(out, topic...)
	out = append(out, event...)
	out = append(out, metadata...)
	return append(out, payload...), nil
}

func split(data []byte, lens []int) ([][]byte, []byte, bool) {
	parts := make([][]byte, 0, len(lens))
	off := 0
	for _, n := range lens {
		if n < 0 || off+n > len(data) {
			return nil, nil, false
		}
		parts = append(parts, data[off:off+n])
		off += n
	}
	return parts, append([]byte(nil), data[off:]...), true
}

func checkU8(values ...string) error {
	for _, v := range values {
		if len(v) > 255 {
			return fmt.Errorf("field exceeds 255 bytes")
		}
	}
	return nil
}
