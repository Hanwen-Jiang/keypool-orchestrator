package workers

import (
	"reflect"
	"strings"
	"testing"
)

func TestRedactorRemovesTransientSecretsFromStructuredValues(t *testing.T) {
	redactor := NewRedactor(map[string]string{
		"apiToken":    "fixture-token-long",
		"overlap":     "token-long",
		"proxySecret": "fixture-proxy-password",
		"empty":       "",
	})
	input := map[string]any{
		"message": "request failed with fixture-token-long",
		"nested": []any{
			"proxy fixture-proxy-password rejected",
			map[string]any{"detail": "fixture-token-long/token-long"},
		},
		"count": 2,
	}

	got := redactor.Value(input)
	serialized := redactor.String("fixture-token-long fixture-proxy-password token-long")
	if strings.Contains(serialized, "fixture-token-long") || strings.Contains(serialized, "fixture-proxy-password") || strings.Contains(serialized, "token-long") {
		t.Fatalf("secret remained in redacted string: %q", serialized)
	}
	if strings.Count(serialized, RedactedMarker) != 3 {
		t.Fatalf("unexpected redacted string: %q", serialized)
	}
	want := map[string]any{
		"message": "request failed with " + RedactedMarker,
		"nested": []any{
			"proxy " + RedactedMarker + " rejected",
			map[string]any{"detail": RedactedMarker + "/" + RedactedMarker},
		},
		"count": 2,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("redacted value mismatch:\n got: %#v\nwant: %#v", got, want)
	}
	if input["message"] != "request failed with fixture-token-long" {
		t.Fatalf("input mutated: %#v", input)
	}
}

func TestRedactorRegistersAttemptLocalSecretsAfterConstruction(t *testing.T) {
	redactor := NewRedactor(nil)
	secret := []byte("ATTEMPT_LOCAL_BROKER_TOKEN")
	redactor.AddSecret(secret)
	if got := redactor.String("token=ATTEMPT_LOCAL_BROKER_TOKEN"); strings.Contains(got, string(secret)) {
		t.Fatalf("attempt-local secret remained in redacted output: %q", got)
	}
}
