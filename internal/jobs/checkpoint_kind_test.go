package jobs

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestCheckpointEnvelopeRequiresKnownKindVersionAndClosedPayload(t *testing.T) {
	payload := map[string]any{
		"category": "stale_remote_config",
		"nodeId":   "sinks.panel.destination_group",
	}
	envelope, err := NewCheckpointEnvelope(CheckpointKindWizardStaleOption, payload)
	if err != nil {
		t.Fatalf("create checkpoint envelope: %v", err)
	}
	document := envelope.Document()
	encoded, err := json.Marshal(document)
	if err != nil {
		t.Fatalf("encode checkpoint envelope: %v", err)
	}
	decoded, err := DecodeCheckpointEnvelope(string(encoded))
	if err != nil {
		t.Fatalf("decode checkpoint envelope: %v", err)
	}
	if decoded.Kind != CheckpointKindWizardStaleOption || decoded.Version != CheckpointVersionV1 ||
		!reflect.DeepEqual(decoded.Payload, payload) {
		t.Fatalf("decoded checkpoint envelope=%#v", decoded)
	}

	for _, raw := range []string{
		`{"version":"v1","payload":{"nodeId":"fixture"}}`,
		`{"kind":"wizard.stale-option","payload":{"nodeId":"fixture"}}`,
		`{"kind":"unknown","version":"v1","payload":{"nodeId":"fixture"}}`,
		`{"kind":"wizard.stale-option","version":"v2","payload":{"nodeId":"fixture"}}`,
		`{"kind":"wizard.stale-option","version":"v1","payload":{}}`,
		`{"kind":"wizard.stale-option","version":"v1","payload":{"nodeId":"fixture"},"extra":true}`,
		`{"kind":"wizard.stale-option","version":"v1","payload":{"nodeId":"fixture"}}{}`,
	} {
		if _, err := DecodeCheckpointEnvelope(raw); err == nil {
			t.Fatalf("invalid checkpoint envelope was accepted: %s", raw)
		}
	}
}

func TestLegacyStaleOptionCheckpointRequiresExplicitCompatibilityDecoder(t *testing.T) {
	legacy := `{"category":"stale_remote_config","nodeId":"sinks.panel.destination_group"}`
	if _, err := DecodeCheckpointEnvelope(legacy); err == nil {
		t.Fatal("strict checkpoint decoder accepted a legacy document")
	}
	decoded, legacyUsed, err := DecodeCheckpointEnvelopeCompatible(legacy)
	if err != nil {
		t.Fatalf("decode legacy checkpoint explicitly: %v", err)
	}
	if !legacyUsed || decoded.Kind != CheckpointKindWizardStaleOption ||
		decoded.Version != CheckpointVersionV1 || decoded.Payload["nodeId"] != "sinks.panel.destination_group" {
		t.Fatalf("legacy checkpoint decode=%#v legacy=%t", decoded, legacyUsed)
	}

	for _, raw := range []string{
		`{"category":"manual_required","resumeCheckpoint":"github.challenge"}`,
		`{"kind":"worker.manual-required","payload":{"resumeCheckpoint":"github.challenge"}}`,
		`{"kind":"wizard.stale-option","version":"v1","payload":{},"category":"stale_remote_config"}`,
	} {
		if _, _, err := DecodeCheckpointEnvelopeCompatible(raw); err == nil {
			t.Fatalf("compatibility decoder accepted non-legacy input: %s", raw)
		}
	}
}

func TestCheckpointEnvelopeDocumentIsAnIndependentClone(t *testing.T) {
	payload := map[string]any{"resumeCheckpoint": "github.challenge"}
	envelope, err := NewCheckpointEnvelope(CheckpointKindWorkerManualRequired, payload)
	if err != nil {
		t.Fatalf("create worker checkpoint envelope: %v", err)
	}
	document := envelope.Document()
	documentPayload := document["payload"].(map[string]any)
	documentPayload["resumeCheckpoint"] = "changed"
	if envelope.Payload["resumeCheckpoint"] != "github.challenge" ||
		strings.Contains(mustCheckpointJSON(t, envelope.Document()), "changed") {
		t.Fatalf("checkpoint envelope was mutated through document=%#v envelope=%#v", document, envelope)
	}
}

func TestCheckpointEnvelopeKindValidatesItsPayload(t *testing.T) {
	for _, test := range []struct {
		kind    CheckpointKind
		payload map[string]any
	}{
		{CheckpointKindWizardStaleOption, map[string]any{"category": "manual_required"}},
		{CheckpointKindWorkerManualRequired, map[string]any{
			"resumeCheckpoint": "github.challenge", "extra": true,
		}},
		{CheckpointKindWorkerManualRequired, map[string]any{
			"resumeCheckpoint": "invalid checkpoint",
		}},
	} {
		if _, err := NewCheckpointEnvelope(test.kind, test.payload); err == nil {
			t.Fatalf("checkpoint kind %s accepted payload=%#v", test.kind, test.payload)
		}
	}
}

func mustCheckpointJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encode checkpoint test value: %v", err)
	}
	return string(encoded)
}
