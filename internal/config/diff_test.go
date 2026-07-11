package config

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestApplyAnswerUnsetsOptionalWithoutMutatingInput(t *testing.T) {
	input := map[string]any{
		"sites": map[string]any{
			"fixture": map[string]any{
				"expires_at": "2027-01-01T00:00:00Z",
				"unlimited":  true,
			},
		},
	}
	question := Question{ID: "sites.fixture.expires_at", UnsetAllowed: true}
	updated, err := ApplyAnswer(input, question, "")
	if err != nil {
		t.Fatalf("apply empty optional answer: %v", err)
	}
	if _, exists := Lookup(updated, question.ID); exists {
		t.Fatalf("optional value was not removed: %#v", updated)
	}
	if original, exists := Lookup(input, question.ID); !exists || original != "2027-01-01T00:00:00Z" {
		t.Fatalf("input was mutated: %#v", input)
	}
	if unlimited, exists := Lookup(updated, "sites.fixture.unlimited"); !exists || unlimited != true {
		t.Fatalf("sibling value changed: %#v", updated)
	}

	if _, err := ApplyAnswer(input, Question{ID: question.ID, Required: true}, ""); err == nil {
		t.Fatal("required question accepted an empty answer")
	}
}

func TestBuildDiffRedactsSecretReferencesAndDisplaysLiveOptionNames(t *testing.T) {
	before := map[string]any{
		"sinks": map[string]any{
			"panel_a": map[string]any{
				"admin_key_ref":     "env://EXAMPLE_OLD_PANEL_KEY",
				"destination_group": "group-old",
			},
		},
	}
	after := map[string]any{
		"sinks": map[string]any{
			"panel_a": map[string]any{
				"admin_key_ref":     "file:///run/secrets/example-panel-key",
				"destination_group": "group-new",
			},
		},
	}
	questions := []Question{
		{ID: "sinks.panel_a.admin_key_ref", Secret: true},
		{ID: "sinks.panel_a.destination_group", OptionSource: "sinks.panel_a.groups"},
	}
	snapshots := map[string]OptionSnapshot{
		"sinks.panel_a.groups": {
			Source:         "sinks.panel_a.groups",
			RevisionSHA256: strings.Repeat("a", 64),
			FetchedAt:      time.Date(2026, 7, 11, 20, 0, 0, 0, time.UTC),
			Options: []Option{
				{ID: "group-old", Name: "Legacy Group"},
				{ID: "group-new", Name: "Primary Group"},
			},
		},
	}
	changes, err := BuildDiff(before, after, questions, snapshots)
	if err != nil {
		t.Fatalf("build redacted diff: %v", err)
	}
	encoded, err := json.Marshal(changes)
	if err != nil {
		t.Fatalf("encode diff: %v", err)
	}
	summary := string(encoded)
	for _, expected := range []string{
		"env://#",
		"file://#",
		"group-old",
		"Legacy Group",
		"group-new",
		"Primary Group",
		strings.Repeat("a", 64),
	} {
		if !strings.Contains(summary, expected) {
			t.Errorf("diff omitted %q: %s", expected, summary)
		}
	}
	for _, forbidden := range []string{"EXAMPLE_OLD_PANEL_KEY", "example-panel-key", "/run/secrets"} {
		if strings.Contains(summary, forbidden) {
			t.Fatalf("diff leaked %q: %s", forbidden, summary)
		}
	}
	first, err := RedactSecretReference("env://EXAMPLE_OLD_PANEL_KEY")
	if err != nil {
		t.Fatalf("redact secret reference: %v", err)
	}
	second, err := RedactSecretReference("env://EXAMPLE_OLD_PANEL_KEY")
	if err != nil || first != second {
		t.Fatalf("secret fingerprint is not stable: first=%q second=%q error=%v", first, second, err)
	}
	different, err := RedactSecretReference("env://EXAMPLE_DIFFERENT_PANEL_KEY")
	if err != nil || different == first {
		t.Fatalf("distinct references have the same display: first=%q different=%q error=%v", first, different, err)
	}
}
