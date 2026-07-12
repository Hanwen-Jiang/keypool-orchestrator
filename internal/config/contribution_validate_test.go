package config

import (
	"strings"
	"testing"
)

func TestValidateContributionValuesAssertsFormatsWithoutExternalReferences(t *testing.T) {
	contribution := Contribution{
		Prefix: "mail.address", SourceID: "mail-address-fixture",
		Schema: map[string]any{
			"type":     "object",
			"required": []any{"endpoint"},
			"properties": map[string]any{
				"endpoint": map[string]any{"type": "string", "format": "uri"},
			},
		},
	}
	valid := map[string]any{
		"mail": map[string]any{
			"address": map[string]any{"endpoint": "https://mail.fixture.invalid"},
		},
	}
	if err := ValidateContributionValues([]Contribution{contribution}, valid); err != nil {
		t.Fatalf("validate contribution URI: %v", err)
	}
	invalid := map[string]any{
		"mail": map[string]any{"address": map[string]any{"endpoint": "not-a-url"}},
	}
	if err := ValidateContributionValues([]Contribution{contribution}, invalid); err == nil ||
		!strings.Contains(err.Error(), "mail.address") {
		t.Fatalf("invalid contribution URI error=%v", err)
	}

	contribution.Schema = map[string]any{"$ref": "https://untrusted.invalid/schema.json"}
	if err := ValidateContributionValues([]Contribution{contribution}, valid); err == nil ||
		!strings.Contains(err.Error(), "external $ref") {
		t.Fatalf("external contribution ref error=%v", err)
	}
}
