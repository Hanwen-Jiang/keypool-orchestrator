package workflow

import (
	"strings"
	"testing"
)

func TestJobIdempotencyKeyUsesCanonicalInputs(t *testing.T) {
	first, err := JobIdempotencyKey(JobIdentity{
		ProfileRevisionID: "profile-revision-fixture",
		TargetID:          "site-fixture",
		Protocol:          "mail-register",
		TriggerKey:        "trigger-fixture-001",
		Request: map[string]any{
			"sites": []any{"site-b", "site-a"},
			"options": map[string]any{
				"count": 2,
				"mode":  "fixture",
			},
		},
	})
	if err != nil {
		t.Fatalf("derive first job key: %v", err)
	}
	second, err := JobIdempotencyKey(JobIdentity{
		ProfileRevisionID: "profile-revision-fixture",
		TargetID:          "site-fixture",
		Protocol:          "mail-register",
		TriggerKey:        "trigger-fixture-001",
		Request: map[string]any{
			"options": map[string]any{
				"mode":  "fixture",
				"count": 2,
			},
			"sites": []any{"site-b", "site-a"},
		},
	})
	if err != nil {
		t.Fatalf("derive reordered job key: %v", err)
	}
	if first != second || len(first) != 64 || strings.Trim(first, "0123456789abcdef") != "" {
		t.Fatalf("job keys first=%q second=%q", first, second)
	}

	changed := []JobIdentity{
		{ProfileRevisionID: "other-revision", TargetID: "site-fixture", Protocol: "mail-register", TriggerKey: "trigger-fixture-001", Request: map[string]any{}},
		{ProfileRevisionID: "profile-revision-fixture", TargetID: "other-site", Protocol: "mail-register", TriggerKey: "trigger-fixture-001", Request: map[string]any{}},
		{ProfileRevisionID: "profile-revision-fixture", TargetID: "site-fixture", Protocol: "gh-session", TriggerKey: "trigger-fixture-001", Request: map[string]any{}},
		{ProfileRevisionID: "profile-revision-fixture", TargetID: "site-fixture", Protocol: "mail-register", TriggerKey: "other-trigger", Request: map[string]any{}},
	}
	baseline, err := JobIdempotencyKey(JobIdentity{
		ProfileRevisionID: "profile-revision-fixture",
		TargetID:          "site-fixture",
		Protocol:          "mail-register",
		TriggerKey:        "trigger-fixture-001",
		Request:           map[string]any{},
	})
	if err != nil {
		t.Fatalf("derive baseline job key: %v", err)
	}
	for _, identity := range changed {
		key, err := JobIdempotencyKey(identity)
		if err != nil {
			t.Fatalf("derive changed job key: %v", err)
		}
		if key == baseline {
			t.Fatalf("changed identity reused baseline key: %#v", identity)
		}
	}
}

func TestDeliveryIdempotencyKeyUsesCredentialSinkAndCanonicalMapping(t *testing.T) {
	first, err := DeliveryIdempotencyKey(DeliveryIdentity{
		CredentialID: "credential-fixture",
		SinkID:       "sink-fixture",
		Mapping: map[string]any{
			"mode":   "openai",
			"groups": []any{"group-1", "group-2"},
		},
	})
	if err != nil {
		t.Fatalf("derive delivery key: %v", err)
	}
	second, err := DeliveryIdempotencyKey(DeliveryIdentity{
		CredentialID: "credential-fixture",
		SinkID:       "sink-fixture",
		Mapping: map[string]any{
			"groups": []any{"group-1", "group-2"},
			"mode":   "openai",
		},
	})
	if err != nil {
		t.Fatalf("derive reordered delivery key: %v", err)
	}
	if first != second || len(first) != 64 {
		t.Fatalf("delivery keys first=%q second=%q", first, second)
	}

	different, err := DeliveryIdempotencyKey(DeliveryIdentity{
		CredentialID: "credential-fixture",
		SinkID:       "other-sink",
		Mapping:      map[string]any{"mode": "openai", "groups": []any{"group-1", "group-2"}},
	})
	if err != nil {
		t.Fatalf("derive changed delivery key: %v", err)
	}
	if different == first {
		t.Fatal("different sink reused delivery idempotency key")
	}
}

func TestIdempotencyInputsMustBeCompleteAndJSONSerializable(t *testing.T) {
	if _, err := JobIdempotencyKey(JobIdentity{}); err == nil {
		t.Fatal("empty job identity was accepted")
	}
	if _, err := DeliveryIdempotencyKey(DeliveryIdentity{}); err == nil {
		t.Fatal("empty delivery identity was accepted")
	}
	if _, err := JobIdempotencyKey(JobIdentity{
		ProfileRevisionID: "profile-fixture",
		TargetID:          "site-fixture",
		Protocol:          "mail-register",
		TriggerKey:        "trigger-fixture",
		Request:           map[string]any{"unsupported": make(chan int)},
	}); err == nil {
		t.Fatal("non-JSON job request was accepted")
	}
}
