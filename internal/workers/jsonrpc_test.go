package workers

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestCodecRoundTripPreservesRequest(t *testing.T) {
	var stream bytes.Buffer
	writer := NewCodec(nil, &stream)
	want := Message{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`7`),
		Method:  "health",
		Params:  json.RawMessage(`{"verbose":true}`),
	}
	if err := writer.Write(want); err != nil {
		t.Fatalf("write message: %v", err)
	}

	reader := NewCodec(&stream, nil)
	got, err := reader.Read()
	if err != nil {
		t.Fatalf("read message: %v", err)
	}
	if got.JSONRPC != want.JSONRPC || string(got.ID) != string(want.ID) || got.Method != want.Method || string(got.Params) != string(want.Params) {
		t.Fatalf("message mismatch: got %#v want %#v", got, want)
	}
}

func TestCodecRejectsWrongJSONRPCVersion(t *testing.T) {
	stream := strings.NewReader("{\"jsonrpc\":\"1.0\",\"id\":1,\"method\":\"health\"}\n")
	_, err := NewCodec(stream, nil).Read()
	if err == nil || !strings.Contains(err.Error(), "jsonrpc version") {
		t.Fatalf("expected version error, got %v", err)
	}
}

func TestCodecRejectsFrameLargerThanLimit(t *testing.T) {
	payload := "{\"jsonrpc\":\"2.0\",\"method\":\"event\",\"params\":\"" + strings.Repeat("x", MaxFrameBytes) + "\"}\n"
	_, err := NewCodec(strings.NewReader(payload), nil).Read()
	if err == nil || !strings.Contains(err.Error(), "frame exceeds") {
		t.Fatalf("expected frame limit error, got %v", err)
	}
}
