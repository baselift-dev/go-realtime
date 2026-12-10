package protocol

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestV2TextRoundTripAndExtraFields(t *testing.T) {
	f, err := DecodeText([]byte(`["11","1","realtime:room","phx_join",{"config":{}},"ignored"]`))
	if err != nil {
		t.Fatal(err)
	}
	if f.WireBinary || f.Topic != "realtime:room" || f.Event != "phx_join" || f.JoinRef != "11" {
		t.Fatalf("unexpected frame: %#v", f)
	}
	out, err := EncodeText(Reply(f.JoinRef, f.Ref, f.Topic, "ok", map[string]any{}))
	if err != nil {
		t.Fatal(err)
	}
	var fields []json.RawMessage
	if err := json.Unmarshal(out, &fields); err != nil {
		t.Fatal(err)
	}
	if len(fields) != 5 || string(fields[3]) != `"phx_reply"` {
		t.Fatalf("unexpected reply: %s", out)
	}
}

func TestEmptyBinaryPushRetainsWireType(t *testing.T) {
	raw := append([]byte{0, 1, 1, 5, 9}, []byte("12topicbroadcast")...)
	f, err := DecodeBinary(raw)
	if err != nil {
		t.Fatal(err)
	}
	if !f.WireBinary || f.Kind != BinaryPush || len(f.Binary) != 0 {
		t.Fatalf("empty binary push lost its wire type: %#v", f)
	}
}

func TestV1TextRoundTrip(t *testing.T) {
	f, err := DecodeText([]byte(`{"topic":"realtime:x","event":"broadcast","payload":{"x":1},"ref":"2","join_ref":"1"}`))
	if err != nil {
		t.Fatal(err)
	}
	out, err := EncodeTextV1(f)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(out, []byte(`"join_ref"`)) || !bytes.Contains(out, []byte(`"ref":"2"`)) {
		t.Fatalf("unexpected V1: %s", out)
	}
	closeFrame := Message("realtime:x", "phx_close", map[string]any{})
	closeFrame.JoinRef = "1"
	out, err = EncodeTextV1(closeFrame)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(out, []byte(`"join_ref"`)) || !bytes.Contains(out, []byte(`"ref":"1"`)) {
		t.Fatalf("unexpected V1 close: %s", out)
	}
	presence := Message("realtime:x", "presence_state", map[string]any{})
	presence.JoinRef = "1"
	out, err = EncodeTextV1(presence)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(out, []byte(`"ref":null`)) {
		t.Fatalf("unexpected V1 presence state ref: %s", out)
	}
}

func TestBinaryFramesMatchNativeContract(t *testing.T) {
	push := append([]byte{0, 2, 3, 5, 5}, []byte("12123topicevent")...)
	push = append(push, 101, 102, 103)
	f, err := DecodeBinary(push)
	if err != nil {
		t.Fatal(err)
	}
	if !f.WireBinary || f.JoinRef != "12" || f.Ref != "123" || f.Topic != "topic" || f.Event != "event" || !bytes.Equal(f.Binary, []byte{101, 102, 103}) {
		t.Fatalf("unexpected push: %#v", f)
	}
	user := append([]byte{3, 2, 3, 5, 10, 14, 0}, []byte(`12123topicuser_event{"store":true}`)...)
	user = append(user, 101, 102, 103)
	f, err = DecodeBinary(user)
	if err != nil {
		t.Fatal(err)
	}
	if f.Encoding != 0 || string(f.Metadata) != `{"store":true}` || !bytes.Equal(f.Binary, []byte{101, 102, 103}) {
		t.Fatalf("unexpected user push: %#v", f)
	}
	want := append([]byte{4, 5, 10, 17, 0}, []byte(`topicuser_event{"replayed":true}`)...)
	want = append(want, 101, 102, 103)
	got, err := EncodeUserBroadcast("topic", "user_event", 0, []byte(`{"replayed":true}`), []byte{101, 102, 103})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("binary mismatch\n got %v\nwant %v", got, want)
	}
}

func TestRejectsOversizedBinaryFields(t *testing.T) {
	long := bytes.Repeat([]byte{'a'}, 256)
	if _, err := EncodeBinaryBroadcast(string(long), "e", nil); err == nil {
		t.Fatal("expected size error")
	}
}
